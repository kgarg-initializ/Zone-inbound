# Storage Bin Allocation Logic

**Service:** `StorageBinAllocationService.java`  
**Triggered by:** `addScannedCase` API (`POST /scanned_cases/{receivingId}`)  
**Execution mode:** Asynchronous, non-blocking — fires after the main transaction commits

---

## Overview

When a case is scanned, the system determines the most appropriate storage bin for the received item and saves it back to `scanned_cases`. This entire process runs in a background thread and never affects the API response.

**Inputs (passed from `addScannedCase`):**

| Parameter | Maps to request field | Description |
|---|---|---|
| `eanUpc` | `ean_upc` | Used to look up the item |
| `qty` | `qty_received` | Quantity received |
| `boxSize` | `size` | Parsed as a number for capacity comparison |
| `scannedCasePrimaryKey` | — | Internal PK of the just-created `scanned_cases` row |
| `warehousePrimaryKey` | — | Internal PK of the warehouse, for scoping all zone queries |

**Output saved to `scanned_cases`:**

| Column | Source |
|---|---|
| `storage_bin` | The selected bin name |
| `zone` | `Sort C` value from `lagp_bin_data` for that bin |

---

## Concurrency & Error Handling

- The allocation is submitted via `@Async("binAllocationExecutor")` — a dedicated thread pool (2 core / 4 max threads).
- It is registered with `TransactionSynchronization.afterCommit()` inside `addScannedCase`, so it only starts after the main `scanned_cases` row is fully committed.
- The entire method body is wrapped in a `try/catch`. Any failure is logged and silently swallowed — it never reaches the API caller.

---

## Step-by-Step Logic

### Step 1 — Resolve Item ID

```
item table: ean_upc → item_id (material)
```

Query `item` using `ean_upc`. If no item is found, log a warning and stop.  
The resolved `item_id` is used as `material` in all subsequent fixbin queries.

---

### Steps 2–4 — Fixed Bin Search (Priority Order)

The algorithm attempts bin types in this strict priority order and stops as soon as an eligible bin is found:

```
1. BFP  →  Non-Loose
2. BFP  →  Loose
3. ST1  →  Non-Loose
4. ST1  →  Loose
```

Both ST1 and BFP use identical internal logic (`findBinFromFixbin`), differing only in the `storageType` value queried.

#### Phase A — Non-Loose Bins (`flagLoose = false`)

> **No replacement loop.** Phase A makes a single attempt. If it fails at any point, execution falls directly to Phase B — there is no retry or bin substitution.

1. Query `fixbin_zone_data` where `material = item_id` AND `storage_type = 'ST1'` (or `'BFP'`).
2. Filter to rows where `flagLoose = false`.
3. Keep only bins where `qty_received <= maximumBinQty` — i.e. the quantity from the POST request fits within the bin's maximum capacity.
4. These are the **non-loose candidates**. Pass them all to LQUA validation (Step 3).
5. Run lagp_bin capacity check (Step 5) across all LQUA survivors; pick the first alphabetically that passes.
6. Only if **no non-loose bin passes both LQUA and lagp** → fall through to Phase B (loose bins). A lagp failure alone (some bins passed LQUA but none passed lagp) still falls through — it does not stop at null.

#### Phase B — Loose Bins (`flagLoose = true`) — Greedy Replacement Algorithm

1. Filter the same fixbin result set to rows where `flagLoose = true`.
2. Sort loose bins alphabetically by `storage_bin`.
3. **Greedy accumulation (LQUA + lagp checked together)** — iterate bins in sorted order; a bin is accepted only if it passes **both** checks inline:
   - Compute `remaining_capacity = maximumBinQty − lqua.total_stock`. Skip if `remaining_capacity ≤ 0` or bin is putaway-blocked (`lqua.pb` is set).
   - Check `lagp_bin_data`: skip if no lagp record exists, or if `lagp.remain_capacity < boxSize`.
   - If both pass: add the bin, subtract its `remaining_capacity` from the quantity still to be covered.
   - Stop as soon as combined `remaining_capacity` of accepted bins `>= qty_received`. If a single bin covers the full qty, only that bin is in the set.
4. If combined capacity of accepted bins `>= qty_received` → return the **first bin alphabetically that passed both LQUA and lagp checks** (i.e. the first bin added to the accepted set, since iteration is in sorted order) ✓
5. If all bins are exhausted before reaching combined capacity `>= qty_received` → **phase fails**; the caller tries the next storage type (BFP) or falls through to AFS fallback.

> There is no separate replacement loop. Bins failing either LQUA or lagp are simply skipped during accumulation.

**Example:**

| Bin | MaxQty | LQUA total_stock | Remaining | lagp passes? |
|-----|--------|------------------|-----------|--------------|
| L01 | 20     | 5                | 15        | ✓            |
| L02 | 15     | 15               | 0 → skip  | —            |
| L03 | 25     | 3                | 22        | ✗ (box too large) |
| L04 | 30     | 0                | 30        | ✓            |
| L05 | 40     | 10               | 30        | ✓            |

`qty_received = 50`

- L01: LQUA ✓, lagp ✓ → accepted (rem=15), unmet = 50−15 = 35
- L02: LQUA ✗ (remaining = 0) → skip
- L03: LQUA ✓, lagp ✗ → skip
- L04: LQUA ✓, lagp ✓ → accepted (rem=30), unmet = 35−30 = 5
- L05: LQUA ✓, lagp ✓ → accepted (rem=30), unmet = 5−30 = −25 → combined ≥ 50, stop
- Return L01 (first accepted, first alphabetically) ✓

---

### Step 3 — LQUA Validation

Applied to every candidate bin before the lagp_bin check. A bin is **rejected** if either condition below is true:

#### 3a — Putaway Block Check

```
SELECT * FROM lqua_data WHERE storage_bin = :bin
```

If any `lqua_data` record for the bin has `pb IS NOT NULL AND pb != ''` → **bin is blocked, skip it**.

#### 3b — Capacity Check via LQUA

```
total_stock = total_stock column value from the lqua_data record for this bin
```

- **Non-loose bins:** If `total_stock + qty_received > fixbin.maximumBinQty` → **bin cannot fit the received quantity, skip it**.
- **Loose bins:** Capacity is not checked here as a separate pass. Instead, `remaining_capacity = maximumBinQty − total_stock` is computed inline during greedy accumulation (Phase B). Any bin with `remaining_capacity ≤ 0` is skipped immediately and never enters the candidate set. See Phase B above for the full algorithm.

Only non-loose bins that pass both checks are carried forward to the lagp_bin check.

---

### Step 4 — BFP Fallback

If zero bins survive the ST1 phases (non-loose and loose both exhausted), repeat Steps 2–3 identically using `storage_type = 'BFP'`.

---

### Step 5 — Capacity Validation via `lagp_bin`

Applied to all LQUA-eligible bins at the end of each phase.

1. Query `lagp_bin_data` for every eligible bin.
2. Remove any bin where the lagp record is missing, `remain_capacity` is null, or `remain_capacity < size` (the numeric `boxSize` from the request).
3. Sort the **remaining** (capacity-eligible) bins **alphabetically ascending**.
4. Select the **first** bin from the sorted list.
5. The selected bin's `sort_c` column becomes the `zone` value.

---

### Step 6 — Save Result

Update the `scanned_cases` row (identified by the primaryKey captured at creation time):

```
scanned_cases.storage_bin = selected bin name
scanned_cases.zone        = Sort C from lagp_bin_data
```

---

### Step 7 — AFS Fallback (when Steps 2–5 find nothing)

Used only when no fixbin-based bin is eligible across all four phases.

#### 7.1 — Find Storage Sections

```sql
SELECT DISTINCT storage_section_id FROM afs_zone_data
WHERE material = :itemId
```

#### 7.2 — Find Candidate Bins via `lagp_section`

```sql
SELECT storage_bin FROM lagp_section_data
WHERE section IN (:sections)
```

Join by: `afs_zone_data.storage_section_id = lagp_section_data.section`

#### 7.3 — Capacity Check (using `lagp_section_data`)

From the `lagp_section_data` records already retrieved in Step 7.2:

1. Remove any record where `remain_capacity < size`.
2. Sort the remaining records alphabetically by `storage_bin`.
3. Select the first record.
4. The selected record's `sort_c` column becomes the `zone` value.

> `lagp_bin_data` is **not** used in the AFS path. Capacity and zone both come from `lagp_section_data`.

#### 7.4 — Save Result

Writes `storage_bin` and `zone` (from `lagp_section_data.sort_c`) to `scanned_cases`.

---

## Priority Summary

```
BFP Non-Loose  ──▶  LQUA validate  ──▶  lagp_bin capacity  ──▶  SELECT
     │ (none eligible)
     ▼
BFP Loose      ──▶  LQUA + lagp inline  ──▶  SELECT
     │ (none eligible)
     ▼
ST1 Non-Loose  ──▶  LQUA validate  ──▶  lagp_bin capacity  ──▶  SELECT
     │ (none eligible)
     ▼
ST1 Loose      ──▶  LQUA + lagp inline  ──▶  SELECT
     │ (none eligible)
     ▼
AFS + lagp_section  ──▶  lagp_section capacity  ──▶  SELECT
     │ (none eligible)
     ▼
  No bin found — log warning, no update made
```

---

## Table & Field Mapping

| Spec term | DB table | Entity | Java field |
|---|---|---|---|
| `fixbin.Material` | `fixbin_zone_data` | `FixbinZoneData` | `material` |
| `fixbin.Typ` | `fixbin_zone_data` | `FixbinZoneData` | `storageType` (`'ST1'` / `'BFP'`) |
| `fixbin.FlagLoose = 'X'` | `fixbin_zone_data` | `FixbinZoneData` | `flagLoose = true` |
| `fixbin.Qty` | _(request field)_ | `ScannedCaseRequest` | `itemsReceived` (`qty_received`) |
| `fixbin.MaxQty` | `fixbin_zone_data` | `FixbinZoneData` | `maximumBinQty` |
| `lqua.storage_bin` | `lqua_data` | `LquaData` | `storageBin` |
| `lqua.total_stock` | `lqua_data` | `LquaData` | `totalStock` |
| `lqua.PB` | `lqua_data` | `LquaData` | `pb` |
| `lagp_bin.remaining_capacity` _(fixbin path)_ | `lagp_bin_data` | `LagpBinData` | `remainCapacity` |
| `lagp_bin.Sort C` _(fixbin path)_ | `lagp_bin_data` | `LagpBinData` | `sortC` |
| `afs.SecIn` | `afs_zone_data` | `AfsZoneData` | `storageSectionId` |
| `lagp_section.Sec` | `lagp_section_data` | `LagpSectionData` | `section` |
| `lagp_section.storage_bin` | `lagp_section_data` | `LagpSectionData` | `storageBin` |
| `lagp_section.remaining_capacity` _(AFS path)_ | `lagp_section_data` | `LagpSectionData` | `remainCapacity` |
| `lagp_section.Sort C` _(AFS path)_ | `lagp_section_data` | `LagpSectionData` | `sortC` |
