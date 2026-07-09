package tech.inveno.app.svc.cc.service;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import lombok.AllArgsConstructor;
import lombok.extern.log4j.Log4j2;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tech.inveno.app.svc.cc.persistence.entities.app.Warehouse;
import tech.inveno.app.svc.cc.persistence.entities.inbound.Item;
import tech.inveno.app.svc.cc.persistence.entities.inbound.ScannedCase;
import tech.inveno.app.svc.cc.persistence.entities.zone.AfsZoneData;
import tech.inveno.app.svc.cc.persistence.entities.zone.FixbinZoneData;
import tech.inveno.app.svc.cc.persistence.entities.zone.LagpBinData;
import tech.inveno.app.svc.cc.persistence.entities.zone.LagpSectionData;
import tech.inveno.app.svc.cc.persistence.entities.zone.LquaData;
import tech.inveno.app.svc.cc.persistence.repository.AfsZoneDataRepository;
import tech.inveno.app.svc.cc.persistence.repository.FixbinZoneDataRepository;
import tech.inveno.app.svc.cc.persistence.repository.ItemRepository;
import tech.inveno.app.svc.cc.persistence.repository.LagpBinDataRepository;
import tech.inveno.app.svc.cc.persistence.repository.LagpSectionDataRepository;
import tech.inveno.app.svc.cc.persistence.repository.LquaDataRepository;
import tech.inveno.app.svc.cc.persistence.repository.ScannedCaseRepository;
import tech.inveno.app.svc.cc.persistence.repository.WarehouseRepository;

@Service
@AllArgsConstructor
@Log4j2
public class StorageBinAllocationServiceOld {

    private static final String ST1 = "ST1";
    private static final String BFP = "BFP";

    private final ItemRepository itemRepository;
    private final FixbinZoneDataRepository fixbinZoneDataRepository;
    private final LquaDataRepository lquaDataRepository;
    private final LagpBinDataRepository lagpBinDataRepository;
    private final LagpSectionDataRepository lagpSectionDataRepository;
    private final AfsZoneDataRepository afsZoneDataRepository;
    private final ScannedCaseRepository scannedCaseRepository;
    private final WarehouseRepository warehouseRepository;

    /**
     * Determines the best storage bin for the received item and updates the scanned_cases record.
     * Runs asynchronously and must not propagate exceptions to the caller.
     */
    @Async("binAllocationExecutor")
    @Transactional
    public void allocateBin(Long scannedCasePrimaryKey, Long warehousePrimaryKey, Long receivingPrimaryKey,
                            String eanUpc, Integer qty, String boxSize) {
        try {
            Warehouse warehouse = warehouseRepository.findById(warehousePrimaryKey)
                    .orElseThrow(() -> new IllegalStateException("Warehouse not found pk=" + warehousePrimaryKey));

            Optional<Item> itemOpt = itemRepository.findFirstByEanUpc(eanUpc);
            if (itemOpt.isEmpty()) {
                log.warn("allocateBin: no item found for eanUpc={}, scannedCase={}", eanUpc, scannedCasePrimaryKey);
                return;
            }
            String material = itemOpt.get().getItemId();
            BigDecimal size = parseSizeOrNull(boxSize);
            BigDecimal qtyReceived = qty != null ? new BigDecimal(qty) : null;

            Set<String> assignedBins = scannedCaseRepository.findAssignedBinsByReceiving(receivingPrimaryKey);

            BinResult result = findBinFromFixbin(warehouse, material, BFP, qtyReceived, size, assignedBins);
            if (result == null) result = findBinFromFixbin(warehouse, material, ST1, qtyReceived, size, assignedBins);
            if (result == null) result = findBinFromAfs(warehouse, material, size, assignedBins);

            if (result == null) {
                log.warn("allocateBin: no eligible bin found for eanUpc={}, scannedCase={}", eanUpc, scannedCasePrimaryKey);
                return;
            }

            ScannedCase scannedCase = scannedCaseRepository.findById(scannedCasePrimaryKey)
                    .orElseThrow(() -> new IllegalStateException("ScannedCase not found pk=" + scannedCasePrimaryKey));
            scannedCase.setStorageBin(result.bin());
            scannedCase.setZone(result.sortC());
            scannedCase.setStorageType(result.storageType());
            scannedCase.setBinType(result.binType());
            scannedCaseRepository.save(scannedCase);

            log.info("allocateBin: assigned bin={}, zone={}, storageType={}, binType={} to scannedCase={}",
                    result.bin(), result.sortC(), result.storageType(), result.binType(), scannedCasePrimaryKey);
        } catch (Exception e) {
            log.error("allocateBin: failed for scannedCase={}, eanUpc={}", scannedCasePrimaryKey, eanUpc, e);
        }
    }

    // ---------- fixbin search ----------

    private BinResult findBinFromFixbin(Warehouse warehouse, String material, String storageType,
                                        BigDecimal qtyReceived, BigDecimal size, Set<String> assignedBins) {
        List<FixbinZoneData> allBins =
                fixbinZoneDataRepository.findByWarehouseAndMaterialAndStorageTypeOrderByStorageBin(warehouse, material, storageType);

        if (allBins.isEmpty()) return null;

        Map<String, BigDecimal> maxQtyByBin = allBins.stream()
                .filter(fb -> fb.getStorageBin() != null && fb.getMaximumBinQty() != null)
                .collect(Collectors.toMap(FixbinZoneData::getStorageBin, FixbinZoneData::getMaximumBinQty, (a, b) -> a));

        // Phase 1: non-loose bins where qty_received <= MaxQty
        List<String> nonLooseCandidates = allBins.stream()
                .filter(fb -> !Boolean.TRUE.equals(fb.getFlagLoose()))
                .filter(fb -> isQtyBelowMax(fb, qtyReceived))
                .map(FixbinZoneData::getStorageBin)
                .filter(Objects::nonNull)
                .filter(bin -> !assignedBins.contains(bin))
                .toList();

        List<String> eligible = lquaValidate(warehouse, nonLooseCandidates, maxQtyByBin, qtyReceived);
        if (!eligible.isEmpty()) {
            BinResult result = applyLagpCapacityCheck(warehouse, eligible, size);
            if (result != null) return new BinResult(result.bin(), result.sortC(), storageType, "non-loose");
        }

        // Phase 2: loose bins — only reached if no non-loose bin passed both LQUA and lagp
        List<FixbinZoneData> looseBins = allBins.stream()
                .filter(fb -> Boolean.TRUE.equals(fb.getFlagLoose()))
                .filter(fb -> fb.getStorageBin() == null || !assignedBins.contains(fb.getStorageBin()))
                .toList();

        if (looseBins.isEmpty()) return null;

        BinResult looseResult = findLooseBinGreedy(warehouse, looseBins, qtyReceived, size);
        return looseResult == null ? null : new BinResult(looseResult.bin(), looseResult.sortC(), storageType, "loose");
    }

    private boolean isQtyBelowMax(FixbinZoneData fb, BigDecimal qtyReceived) {
        if (qtyReceived == null || fb.getMaximumBinQty() == null) return false;
        return qtyReceived.compareTo(fb.getMaximumBinQty()) <= 0;
    }

    // ---------- loose bin greedy replacement ----------

    private BinResult findLooseBinGreedy(Warehouse warehouse, List<FixbinZoneData> looseBins,
                                         BigDecimal qtyReceived, BigDecimal size) {
        if (looseBins.isEmpty()) return null;

        List<FixbinZoneData> ordered = looseBins.stream()
                .filter(fb -> fb.getStorageBin() != null && fb.getMaximumBinQty() != null)
                .sorted(Comparator.comparing(FixbinZoneData::getStorageBin))
                .toList();

        if (ordered.isEmpty()) return null;

        // Greedy accumulation — each bin must pass LQUA (not blocked, remaining > 0) AND lagp (remain_capacity >= boxSize).
        // Accumulate in alphabetical order until combined remaining capacity >= qty_received (or until exhausted).
        // Returns the first qualifying bin alphabetically (i.e. candidates.get(0)).
        BinResult firstCandidate = null;
        BigDecimal unmet = qtyReceived != null ? qtyReceived : BigDecimal.ONE;

        for (FixbinZoneData fb : ordered) {
            if (unmet.compareTo(BigDecimal.ZERO) <= 0) break;

            BigDecimal rem = lquaRemainingCapacity(warehouse, fb);
            if (rem == null) continue;

            Optional<LagpBinData> lagpOpt = lagpBinDataRepository.findFirstByWarehouseAndStorageBin(warehouse, fb.getStorageBin());
            if (lagpOpt.isEmpty()) continue;
            LagpBinData lagp = lagpOpt.get();
            if (size != null && (lagp.getRemainCapacity() == null || lagp.getRemainCapacity().compareTo(size) < 0)) continue;

            if (firstCandidate == null) firstCandidate = new BinResult(fb.getStorageBin(), lagp.getSortC(), null, null);
            unmet = unmet.subtract(rem);
        }

        return unmet.compareTo(BigDecimal.ZERO) <= 0 ? firstCandidate : null;
    }

    // Returns maxQty - totalStock if the bin is eligible (not putaway-blocked, has positive remaining capacity); else null.
    private BigDecimal lquaRemainingCapacity(Warehouse warehouse, FixbinZoneData fb) {
        List<LquaData> records = lquaDataRepository.findByWarehouseAndStorageBin(warehouse, fb.getStorageBin());
        if (records.stream().anyMatch(l -> l.getPb() != null && !l.getPb().isBlank())) return null;
        Integer totalStock = records.stream().findFirst().map(LquaData::getTotalStock).orElse(0);
        BigDecimal remaining = fb.getMaximumBinQty().subtract(new BigDecimal(totalStock));
        return remaining.compareTo(BigDecimal.ZERO) > 0 ? remaining : null;
    }

    // ---------- LQUA validation ----------

    private List<String> lquaValidate(Warehouse warehouse, List<String> candidates, Map<String, BigDecimal> maxQtyByBin,
                                      BigDecimal qtyReceived) {
        List<String> eligible = new ArrayList<>();
        for (String bin : candidates) {
            List<LquaData> records = lquaDataRepository.findByWarehouseAndStorageBin(warehouse, bin);

            boolean blocked = records.stream()
                    .anyMatch(l -> l.getPb() != null && !l.getPb().isBlank());
            if (blocked) continue;

            Integer totalStock = records.stream()
                    .findFirst()
                    .map(LquaData::getTotalStock)
                    .orElse(0);
            BigDecimal maxQty = maxQtyByBin.get(bin);
            if (maxQty != null) {
                BigDecimal stock = new BigDecimal(totalStock);
                boolean full = qtyReceived != null
                        ? stock.add(qtyReceived).compareTo(maxQty) > 0
                        : stock.compareTo(maxQty) >= 0;
                if (full) continue;
            }

            eligible.add(bin);
        }
        return eligible;
    }

    // ---------- lagp_bin capacity check ----------

    private BinResult applyLagpCapacityCheck(Warehouse warehouse, List<String> eligible, BigDecimal size) {
        record BinCandidate(String bin, LagpBinData lagp) {}

        return eligible.stream()
                .map(bin -> lagpBinDataRepository.findFirstByWarehouseAndStorageBin(warehouse, bin)
                        .map(lagp -> new BinCandidate(bin, lagp))
                        .orElse(null))
                .filter(Objects::nonNull)
                .filter(bc -> size == null || (bc.lagp().getRemainCapacity() != null
                        && bc.lagp().getRemainCapacity().compareTo(size) >= 0))
                .sorted(Comparator.comparing(BinCandidate::bin))
                .findFirst()
                .map(bc -> new BinResult(bc.bin(), bc.lagp().getSortC(), null, null))
                .orElse(null);
    }

    // ---------- AFS fallback ----------

    private BinResult findBinFromAfs(Warehouse warehouse, String material, BigDecimal size, Set<String> assignedBins) {
        List<AfsZoneData> afsList = afsZoneDataRepository.findByWarehouseAndMaterial(warehouse, material);

        List<String> sections = afsList.stream()
                .map(AfsZoneData::getStorageSectionId)
                .filter(s -> s != null && !s.isBlank())
                .distinct()
                .toList();

        if (sections.isEmpty()) return null;

        return lagpSectionDataRepository.findByWarehouseAndSectionIn(warehouse, sections).stream()
                .filter(s -> s.getStorageBin() != null && !s.getStorageBin().isBlank())
                .filter(s -> !assignedBins.contains(s.getStorageBin()))
                .filter(s -> size == null || s.getRemainCapacity() == null
                        || s.getRemainCapacity().compareTo(size) >= 0)
                .sorted(Comparator.comparing(LagpSectionData::getStorageBin))
                .findFirst()
                .map(s -> new BinResult(s.getStorageBin(), s.getSortC(), s.getStorageType(), null))
                .orElse(null);
    }

    // ---------- helpers ----------

    private BigDecimal parseSizeOrNull(String boxSize) {
        if (boxSize == null || boxSize.isBlank()) return null;
        try {
            float size = Float.parseFloat(boxSize.trim());
            return BigDecimal.valueOf(size);
        } catch (NumberFormatException e) {
            log.warn("allocateBin: cannot parse boxSize as float: '{}'", boxSize);
            return null;
        }
    }

    private record BinResult(String bin, String sortC, String storageType, String binType) {}
}
