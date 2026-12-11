"""Dummy data generation for UK Indices of Deprivation 2025.

This module provides functions to generate synthetic deprivation index data
for testing and development purposes. The data includes LSOA codes mapped to
IMD (Index of Multiple Deprivation) ranks and deciles.
"""

import pandas as pd


def generate_deprivation_index_data(
    lsoa_codes: list[str],
    fields_list: list[str] | None = None,
) -> pd.DataFrame:
    """Generates deprivation index data for given LSOA codes.

    Args:
        lsoa_codes: List of LSOA (Lower Layer Super Output Area) codes to generate
            deprivation data for. These should be real UK LSOA codes that postcodes
            would map to in the ONSPD.
        fields_list: List of columns to include. If None, includes all available
            deprivation fields. Defaults to None.

    Returns:
        A DataFrame containing deprivation index data with the following
        columns (when included in fields_list):
        - lsoa_code: LSOA code from input list
        - imd_rank: IMD rank where 1 is most deprived
        - imd_decile: IMD decile (1-10, 1 = most deprived 10%)

    Note:
        This function takes real LSOA codes as input and assigns IMD ranks based on
        position. The LSOA codes should be valid UK LSOA format (e.g., E01000001).
        The IMD ranks are assigned in order (1, 2, 3, ...) from most to least deprived.

    Example:
        >>> lsoa_codes = ["E01000001", "E01000002", "E01000003"]
        >>> data = generate_deprivation_index_data(lsoa_codes)
        >>> print(data)
          lsoa_code  imd_rank  imd_decile
        0  E01000001         1           1
        1  E01000002         2           2
        2  E01000003         3           3

    """
    if fields_list is None:
        fields_list = [
            "lsoa_code",
            "imd_rank",
            "imd_decile",
        ]

    num_lsoas = len(lsoa_codes)

    imd_ranks = list(range(1, num_lsoas + 1))

    imd_deciles = []
    for rank in imd_ranks:
        decile = ((rank - 1) * 10) // num_lsoas + 1
        imd_deciles.append(decile)

    data: dict[str, list] = {
        "lsoa_code": lsoa_codes,
        "imd_rank": imd_ranks,
        "imd_decile": imd_deciles,
    }

    df = pd.DataFrame(data)

    existing_fields = [f for f in fields_list if f in df.columns]
    if existing_fields:
        df = df[existing_fields]

    return df
