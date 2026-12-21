from datetime import date
from typing import Any, Iterator
import pathlib
import warnings
import os
from natsort import natsorted
from tqdm import tqdm
from . import GenericAlgorithm, GeoTIFFHandler
from ..utils import load_tif_image
import cupy as cp
import numpy as np
from ..downloads import rainfall
from .. import config as cfg
from ..rainfall_archive import ANTECEDENT_DAYS
from ..lulc_mapping import (
    lulc_cache_key_for_timestamp,
    map_lulc_to_dynamic_world,
    nodata_lulc_value_for_source,
)

class Runoff(GenericAlgorithm):
    """
    This one saves outputs in main function. It is part of a generator. It is consumed by timeseries.py
    """
    def load_inputs(self) -> None:
        self.rainfall_iter = rainfall.Load_from_database()
        # The rain of the days before the run (cfg.LEAD_IN_RAINFALL), for its first 5 days.
        lead_in = getattr(cfg, "LEAD_IN_RAINFALL", None)
        self.lead_in_iter = (
            rainfall.Load_from_database(
                zarr_path=lead_in["zarr_path"],
                dates=lead_in["dates"],
                lut_from=self.rainfall_iter,
            )
            if lead_in
            else None
        )

    def load_sr_inputs(self) -> tuple[cp.ndarray, cp.ndarray, cp.ndarray]:
        soil = cp.asarray(self.tif_handler.load_with_padding(cfg.SOIL_PATH))
        source = getattr(cfg, "LULC_SOURCE", "dynamicworld")
        raw_lulc = cp.asarray(
            self.tif_handler.load_with_padding(
                cfg.LULC_PATH,
                fill_value=nodata_lulc_value_for_source(source),
            )
        )
        # Slope gradient (m/m) from its own raster onto the reference grid; the
        # reference grid (DEMFILE_PATH) is the terrain raster, not a slope.
        # Pixels without a slope value (NaN, or outside the raster) count as flat.
        slope = cp.asarray(
            self.tif_handler.load_with_padding(cfg.SLOPE_PATH, fill_value=0.0)
        )
        slope = cp.nan_to_num(slope.astype(cp.float32), nan=0.0, posinf=0.0, neginf=0.0)
        return soil, raw_lulc, slope

    def sr_cache_key(self, timestamp: date | str) -> str:
        return lulc_cache_key_for_timestamp(
            getattr(cfg, "LULC_SOURCE", "dynamicworld"),
            timestamp,
        )

    def compute_sr_for_timestamp(
        self, soil: cp.ndarray, raw_lulc: cp.ndarray, slope: cp.ndarray, timestamp: date | str
    ) -> tuple[cp.ndarray, cp.ndarray, cp.ndarray]:
        source = getattr(cfg, "LULC_SOURCE", "dynamicworld")
        sr_key = self.sr_cache_key(timestamp)
        self.logger.info("Preparing SR for LULC source=%s key=%s", source, sr_key)
        mapped_lulc = map_lulc_to_dynamic_world(raw_lulc, source, timestamp)
        try:
            return self.compute_sr_and_CNs(soil, mapped_lulc, slope)
        finally:
            if mapped_lulc is not raw_lulc:
                del mapped_lulc

    def sr_for(
        self,
        sr_state: dict[str, Any],
        soil: cp.ndarray,
        raw_lulc: cp.ndarray,
        slope: cp.ndarray,
        timestamp: date | str,
    ) -> tuple[cp.ndarray, cp.ndarray, cp.ndarray]:
        """(sr1, sr2, sr3) for the LULC of timestamp, kept in sr_state and made again only when
        the LULC key changes (the previous ones are freed first)."""
        sr_key = self.sr_cache_key(timestamp)
        if sr_state.get("key") != sr_key:
            sr_state.pop("sr", None)
            sr_state["sr"] = self.compute_sr_for_timestamp(soil, raw_lulc, slope, timestamp)
            sr_state["key"] = sr_key
            self.logger.info("Loaded SR for LULC key %s", sr_key)
        return sr_state["sr"]

    def main(self):
        # pathlib.Path(cfg.RUNOFFS_FOLDER).mkdir(parents=True, exist_ok=True)

        antecedent_images = []
        P5_sum = None
        previous_Runoff = None
        soil, raw_lulc, slope = self.load_sr_inputs()
        sr_state = {}

        # The days before the run: the antecedent rain of its first ANTECEDENT_DAYS days.
        lead_in_images = None
        if getattr(self, "lead_in_iter", None) is not None:
            lead_in_images = []
            for file in self.lead_in_iter.main():
                image = self.tif_handler.load_with_padding_inner(file['crs'], file['data'], file['bounds'])
                np.nan_to_num(image, copy=False)
                lead_in_images.append(image)

        for index, file in enumerate(self.rainfall_iter.main()):
            # self.logger.info(f"Processing file {index}")
            img = self.tif_handler.load_with_padding_inner(file['crs'], file['data'], file['bounds'])

            np.nan_to_num(img, copy=False)

            if len(antecedent_images) == ANTECEDENT_DAYS:
                if P5_sum is None:
                    P5_sum = cp.sum(cp.stack([cp.asarray(i) for i in antecedent_images]), axis=0)
                    lead_in_images = None
                    # self.logger.info("4. Initial antecedent sum creation")

                # if previous_Runoff is not None:
                #     P_sum += previous_Runoff
                #     P5_sum += previous_Runoff
                    # self.logger.info("6. Add previous runoff")

                P_sum = cp.asarray(img)

                # check_numerical_stability(P_sum, "P_sum")
                # check_numerical_stability(P5_sum, "P5_sum")
                # assert check_physical_range(P_sum, "P_sum", min_val=0.0)
                # assert check_physical_range(P5_sum, "P5_sum", min_val=0.0)

                # cp.cuda.set_allocator(cp.cuda.MemoryPool().malloc)
                # with cp.cuda.memory_hooks.DebugPrintHook():
                R = LegacyCodes.calculate_runoff_cupy(
                    P_sum, P5_sum, *self.sr_for(sr_state, soil, raw_lulc, slope, file['timestamp'])
                )
                # self.logger.info("8. Calculate runoff")

                # previous_Runoff = LegacyCodes.transfer_flow(destination_index, R)

                # self.test_raster(previous_Runoff, index, file)

                # positive_inf_check = cp.isposinf(cp.asarray(previous_Runoff))
                # negative_inf_check = cp.isneginf(cp.asarray(previous_Runoff))
                # nan_check= cp.isnan(cp.asarray(previous_Runoff))
                # if cp.sum(positive_inf_check) > 0 or cp.sum(negative_inf_check) > 0:
                #     logger.warning(f"Infinity values found in the transferred runoff data at index {index} and rainfall file {file}. They will be replaced with NaN.")
                # elif cp.sum(nan_check) > 0:
                #     logger.warning(f"NaN values found in the transferred runoff data at index {index} and rainfall file {file}. They will be preserved as NaN.")

                # print("test")

                # self.logger.info("9. Transfer flow")

                # self.tif_handler.save_tiff(cp.asnumpy(R), os.path.join(cfg.RUNOFFS_FOLDER, f'runoff_simulation_{index}.tif'))
                # self.logger.info("10. write runoff simulation result")
                # runoff_rasters.append(R.get())
                self.tif_handler.save_geozarr_time(R.get(), file['timestamp'], cfg.RUNOFFS_FOLDER, "runoff")
                old_img = cp.asarray(antecedent_images.pop(0))
                P5_sum = P5_sum - old_img + P_sum
                antecedent_images.append(img)
                del old_img, P_sum
                yield (img, R, file['timestamp'])

            else:
                # The first days: their antecedent rain is partly before the run. With the
                # lead-in, add up the 5 days before the day afresh (as P5_sum is first made);
                # without it, these days have no runoff.
                R = None
                if lead_in_images is not None:
                    window = lead_in_images[len(antecedent_images):] + antecedent_images
                    P5_first = cp.sum(cp.stack([cp.asarray(i) for i in window]), axis=0)
                    P_first = cp.asarray(img)
                    R = LegacyCodes.calculate_runoff_cupy(
                        P_first, P5_first, *self.sr_for(sr_state, soil, raw_lulc, slope, file['timestamp'])
                    )
                    self.tif_handler.save_geozarr_time(R.get(), file['timestamp'], cfg.RUNOFFS_FOLDER, "runoff")
                    del P_first, P5_first, window
                antecedent_images.append(img)
                yield (img, R, file['timestamp'])

        sr_state.clear()
        del soil, raw_lulc, slope, antecedent_images, P5_sum
        self.logger.info("Done runoff sim")
        # return runoff_rasters

    def compute_sr_and_CNs(
        self, soil: cp.ndarray, lulc: cp.ndarray, slope: cp.ndarray
    ) -> tuple[cp.ndarray, cp.ndarray, cp.ndarray]:
        """
            Returns sr1, sr2 and sr3 cupy arrays.
        """

        # check_numerical_stability(soil, "soil")
        # check_numerical_stability(lulc, "lulc")
        # check_numerical_stability(slope, "slope")
        # check_physical_range(soil, "soil", min_val=0, max_val=4)
        # check_physical_range(lulc, "lulc", min_val=0, max_val=7)
        # check_physical_range(slope, "slope", min_val=0.0)

        self.logger.info("Calculating SR ...")

        CN2 = LegacyCodes.compute_cn2(soil, lulc)
        CN1 = LegacyCodes.compute_cn1(CN2)
        CN3 = LegacyCodes.compute_cn3(CN2)

        # check_numerical_stability(CN2, "CN2")
        # check_numerical_stability(CN1, "CN1")
        # check_numerical_stability(CN3, "CN3")

        p1 = LegacyCodes.compute_part1(CN3, CN2)
        p2 = LegacyCodes.compute_part2(slope)

        CN2a = LegacyCodes.compute_CN2a(p1, p2, CN2)
        CN1a = LegacyCodes.compute_CN1a(CN2a)
        CN3a = LegacyCodes.compute_CN3a(CN2a)

        # check_numerical_stability(CN2a, "CN2a")
        # check_numerical_stability(CN1a, "CN1a")
        # check_numerical_stability(CN3a, "CN3a")
        # assert check_physical_range(CN2a, "CN2a", min_val=0.0, max_val=100.0)
        # assert check_physical_range(CN1a, "CN1a", min_val=0.0, max_val=100.0)
        # assert check_physical_range(CN3a, "CN3a", min_val=0.0, max_val=100.0)

        sr1 = LegacyCodes.compute_sr(CN1a)
        sr2 = LegacyCodes.compute_sr(CN2a)
        sr3 = LegacyCodes.compute_sr(CN3a)

        # check_numerical_stability(sr1, "sr1")
        # check_numerical_stability(sr2, "sr2")
        # check_numerical_stability(sr3, "sr3")
        # assert check_physical_range(sr1, "sr1", min_val=0.0)
        # assert check_physical_range(sr2, "sr2", min_val=0.0)
        # assert check_physical_range(sr3, "sr3", min_val=0.0)

        self.logger.info("Just completed calculating SR")

        return sr1, sr2, sr3

def static_all_methods(cls: type) -> type:
    for name, attr in cls.__dict__.items():
        if callable(attr):
            setattr(cls, name, staticmethod(attr))
    return cls

@static_all_methods
class LegacyCodes:

    def compute_cn2(soil: cp.ndarray, lulc: cp.ndarray) -> cp.ndarray:
        """
        Compute CN2 values from soil and lulc matrices using CuPy.

        Parameters:
            soil (cp.ndarray): HYSOGs250m hydrologic soil group: 1-4 = A-D,
                11-14 = A/D, B/D, C/D, D/D, 0 = no soil group.
            lulc (cp.ndarray): LULC class matrix (values 0–7).

        Returns:
            cp.ndarray: CN2 values.
        """
        # Define lookup table [soil_type][lulc_class]
        LUT = cp.array([
            [ 0,  0,  0,  0,  0,  0,  0,  0],  # soil 0: not used, see below
            [ 0, 30, 39,  0, 64, 39, 82, 49],  # soil 1
            [ 0, 55, 61,  0, 75, 61, 88, 69],  # soil 2
            [ 0, 70, 74,  0, 82, 74, 91, 79],  # soil 3
            [ 0, 77, 80,  0, 85, 80, 93, 84],  # soil 4
        ], dtype=cp.int32)

        soil = soil.astype(cp.int32)
        # No soil group (0; mostly rock, ice and water in the far north): group D,
        # the highest runoff potential. Water pixels keep CN2 0 whatever the soil.
        soil = cp.where(soil == 0, 4, soil)
        # Dual groups 11-14 (water table within 60 cm) become D, as Ross et al.
        # (2018, Sci. Data 5:180091, HYSOGs250m) allow for users not using them.
        soil = cp.clip(soil, 1, 4)
        lulc = cp.clip(lulc.astype(cp.int32), 0, 7)

        # Apply lookup
        CN2 = LUT[soil, lulc]

        del soil, lulc, LUT

        return CN2

    @staticmethod   # this should happen for other funcs also, idk why isn't happening
    def compute_cn1(CN2: cp.ndarray) -> cp.ndarray:
        """
        Compute CN1 from CN2 using the formula: CN1 = -75 * CN2 / (CN2 - 175)

        Parameters:
            CN2 (cp.ndarray): Curve Number 2 matrix (usually int or float)

        Returns:
            cp.ndarray: CN1 values as float32
        """
        CN2 = CN2.astype(cp.float32)
        denom = CN2 - 175
        # Prevent division by zero
        denom = cp.where(denom == 0, cp.finfo(cp.float32).eps, denom)
        CN1 = (-75 * CN2) / denom

        del denom

        return CN1

    def compute_cn3(CN2: cp.ndarray) -> cp.ndarray:
        """
        Compute CN3 from CN2 using the formula:
            CN3 = CN2 * (e ** (0.00673 * (100 - CN2)))

        Parameters:
            CN2 (cp.ndarray): CuPy array of Curve Number 2 values.

        Returns:
            cp.ndarray: CuPy array of CN3 values.
        """
        CN2 = CN2.astype(cp.float32)
        exponent = 0.00673 * (100.0 - CN2)
        CN3 = CN2 * cp.exp(exponent)

        del exponent, CN2

        return CN3

    def compute_part1(CN3: cp.ndarray, CN2: cp.ndarray) -> cp.ndarray:
        CN3 = CN3.astype(cp.float32)
        CN2 = CN2.astype(cp.float32)
        p1 = (CN3 - CN2) / 3.0

        del CN3, CN2

        return p1

    def compute_part2(slope: cp.ndarray) -> cp.ndarray:
        slope = slope.astype(cp.float32)
        p2 = 1.0 - 2.0 * cp.exp(-13.86 * slope)

        del slope

        return p2

    def compute_CN2a(part1: cp.ndarray, part2: cp.ndarray, CN2: cp.ndarray) -> cp.ndarray:
        # Ensure type consistency
        part1 = part1.astype(cp.float32)
        part2 = part2.astype(cp.float32)
        CN2 = CN2.astype(cp.float32)

        CN2a = part1 * part2 + CN2

        del part1, part2, CN2

        return CN2a

    def compute_CN1a(CN2a: cp.ndarray) -> cp.ndarray:
        CN2a = CN2a.astype(cp.float32)
        CN1a = 4.2 * CN2a / (10 - 0.058 * CN2a)

        del CN2a

        return CN1a

    def compute_CN3a(CN2a: cp.ndarray) -> cp.ndarray:
        CN2a = CN2a.astype(cp.float32)
        CN3a = 23 * CN2a / (10 + 0.13 * CN2a)

        del CN2a

        return CN3a

    def compute_sr(CN: cp.ndarray) -> cp.ndarray:
        CN = CN.astype(cp.float32)

        # Mask where CN is invalid (e.g., 0 or very small)
        mask = CN <= 10
        CN = cp.where(mask, 100.0, CN)  # default value or np.nan

        # Clip CN to range 30–100
        CN = cp.clip(CN, 30.0, 100.0)

        sr = (25400.0 / CN) - 254.0

        # # Optional: mask output back where CN was invalid
        # sr = cp.where(mask, -254.0, sr)

        del CN, mask

        return sr

    def sum_tif_images(images: cp.ndarray | list[cp.ndarray], start: int, end: int) -> cp.ndarray:
        """
        Sum multiple TIFF images using CuPy on the GPU.
        """
        return cp.sum(images[start:end], axis=0)


    def calculate_p_and_p5(file_paths: list[str]) -> tuple[cp.ndarray, cp.ndarray]:
        """
        Load images, convert to CuPy, and compute total precipitation sums.
        """
        images = [cp.asarray(load_tif_image(fp), dtype=cp.float32) for fp in file_paths]
        total_sum = cp.sum(images, axis=0)
        mid_sum = cp.sum(images[-2:], axis=0) if len(images) >= 2 else total_sum
        return total_sum, mid_sum

    @staticmethod
    def calculate_runoff_cupy(
        P: cp.ndarray, P5: cp.ndarray, sr1: cp.ndarray, sr2: cp.ndarray, sr3: cp.ndarray
    ) -> cp.ndarray:
        """
        Daily runoff by the standard SCS-CN method (NEH-4; Model 2 in Mishra et al. 2005, Hydrol.
        Process. 19:2701, Table I):

            Q = (P - Ia)^2 / (P - Ia + S),  Ia = 0.2 S,  Q = 0 when P < Ia,

        with antecedent moisture handled only by switching S between AMC I, II and III by the
        previous 5-day rain P5 (<= 35 mm, 35-52.5 mm, > 52.5 mm). The Mishra-Singh M term is not
        used: it is another way of accounting for the same antecedent rain, and our CNs come from
        the NEH-4 tables, which belong to this method.
        Ensures runoff >= 0 and handles NaN inputs (NaN in any input -> NaN output).

        Args:
            P (cp.ndarray): Precipitation matrix.
            P5 (cp.ndarray): 5-day antecedent precipitation matrix.
            sr1 (cp.ndarray): Potential maximum retention for AMC I (S derived from CN1).
            sr2 (cp.ndarray): Potential maximum retention for AMC II (S derived from CN2).
            sr3 (cp.ndarray): Potential maximum retention for AMC III (S derived from CN3).

        Returns:
            cp.ndarray: Calculated runoff matrix, with NaN where any input was NaN.
        """
        # Optional: Check if inputs are indeed CuPy arrays (if function might receive others)
        # P = cp.asarray(P) # etc. for all inputs

        # --- 0. Input Validation (Optional but Recommended) ---
        if not P.shape == P5.shape == sr1.shape == sr2.shape == sr3.shape:
            raise ValueError("All input CuPy arrays must have the same shape.")

        # --- 1. Handle NaN Inputs: Create combined mask ---
        # If any input pixel is NaN, the output for that pixel will be NaN.

        # --- 2. Calculate Intermediate Terms (Initial Abstraction) ---
        Ia1 = 0.2 * sr1
        Ia2 = 0.2 * sr2
        Ia3 = 0.2 * sr3

        # --- 3. Calculate Potential Runoff Values (Q1, Q2, Q3) ---
        # Suppress potential division-by-zero or invalid value warnings as we handle them
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", category=RuntimeWarning)

            # Standard SCS-CN: Q = (P - Ia)^2 / (P - Ia + S).
            # (Until local-runoff-3.0 this was the Mishra-Singh form (P - Ia)(P - Ia + M) /
            # (P - Ia + M + S), with M added on top of the AMC switching; the GEE code and the
            # older local code also had P + Ia in the denominator.)
            den = P - Ia1 + sr1
            num = (P - Ia1) ** 2
            Q1 = cp.where(den != 0, num / den, 0.0).astype(cp.float64)

            den = P - Ia2 + sr2
            num = (P - Ia2) ** 2
            Q2 = cp.where(den != 0, num / den, 0.0).astype(cp.float64)

            den = P - Ia3 + sr3
            num = (P - Ia3) ** 2
            Q3 = cp.where(den != 0, num / den, 0.0).astype(cp.float64)

            del den, num

        # --- 4. Define Conditions using Boolean Masks ---
        # Basic precipitation conditions: P must be >= Initial Abstraction (Ia)
        condP = (P >= Ia1)
        condAMC = (P5 >= 0) & (P5 <= 35)
        condQ_pos = (Q1 >= 0)
        cond1_full = condP & condAMC & condQ_pos

        condP = (P >= Ia2)
        condAMC = (P5 > 35) & (P5 <= 52.5)
        condQ_pos = (Q2 >= 0)
        cond2_full = condP & condAMC & condQ_pos

        condP = (P >= Ia3)
        condAMC = (P5 >= 0) & (P5 > 52.5)  # Corresponds to the third check in GEE ternary
        condQ_pos = (Q3 >= 0)
        cond3_full = condP & condAMC & condQ_pos

        del condP, condAMC, condQ_pos
        del Ia1, Ia2, Ia3

        # Antecedent Moisture Conditions based on documented P5 thresholds.

        # Runoff non-negativity conditions (Q must be >= 0) from GEE expression

        # Combine all conditions for each case
        # These directly represent the full condition before the '?' in the GEE expression

        # --- 5. Apply Conditions using Nested cp.where (Mirrors GEE Ternary Logic) ---
        # This structure directly implements: cond1 ? Q1 : (cond2 ? Q2 : (cond3 ? Q3 : 0))
        final_runoff = cp.where(cond1_full, Q1,             # If Cond1 is true, use Q1
                        cp.where(cond2_full, Q2,         # Else, if Cond2 is true, use Q2
                            cp.where(cond3_full, Q3,     # Else, if Cond3 is true, use Q3
                                0.0)))                   # Else (all conditions false), use 0.0

        del cond1_full, cond2_full, cond3_full

        # --- 6. Apply NaN Mask ---
        # Ensure any pixel that had NaN in any input results in NaN output
        # Note: cp.where might already propagate NaNs correctly in many cases,
        # but applying the mask explicitly guarantees it.

        nan_mask = cp.isnan(P) | cp.isnan(P5) | cp.isnan(sr1) | cp.isnan(sr2) | cp.isnan(sr3)

        final_runoff[nan_mask] = cp.nan

        return final_runoff


    def runoff_total_volume(runoff: cp.ndarray) -> cp.ndarray:
        nan_mask = cp.isnan(runoff)
        runoff[~nan_mask] = runoff[~nan_mask] * 900
        return runoff

    # Define the kernel
    transfer_kernel = cp.RawKernel(r'''
    extern "C" __global__
    void transfer_flow(const int* F, const float* V, float* V_out, int size) {
        int i = blockIdx.x * blockDim.x + threadIdx.x;
        if (i >= size) return;

        int dest = F[i];  // Get destination index
        if (dest >= 0 && dest < size) {
            atomicAdd(&V_out[dest], V[i]);  // Transfer value to destination
        }
    }
    ''', 'transfer_flow')

    # Function to execute the kernel
    def transfer_flow(F: np.ndarray | cp.ndarray, V: np.ndarray | cp.ndarray) -> cp.ndarray:
        F_cp = cp.asarray(F, dtype=cp.int32)
        V_cp = cp.asarray(V, dtype=cp.float32)
        V_out = cp.zeros_like(V_cp)  # Initialize output matrix

        size = F_cp.size
        threads_per_block = 256
        blocks_per_grid = (size + threads_per_block - 1) // threads_per_block


        # Launch the kernel
        LegacyCodes.transfer_kernel((blocks_per_grid,), (threads_per_block,), (F_cp, V_cp, V_out, size))

        return V_out
