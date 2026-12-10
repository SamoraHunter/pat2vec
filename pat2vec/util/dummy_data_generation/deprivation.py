"""Dummy data generation for UK Indices of Deprivation 2025.

This module provides functions to generate synthetic deprivation index data
for testing and development purposes. The data includes LSOA codes mapped to
IMD (Index of Multiple Deprivation) ranks and deciles.
"""

import pandas as pd


def generate_deprivation_index_data(
    num_lsoas: int = 100,
    fields_list: list[str] | None = None,
) -> pd.DataFrame:
    """Generates dummy deprivation index data for LSOA areas.

    Args:
        num_lsoas: Number of LSOA (Lower Layer Super Output Area) records to generate.
            Defaults to 100 for testing purposes.
        fields_list: List of columns to include. If None, includes all available
            deprivation fields. Defaults to None.

    Returns:
        A DataFrame containing synthetic deprivation index data with the following
        columns (when included in fields_list):
        - lsoa_code: Synthetic LSOA code (e.g., E01000001)
        - imd_rank: IMD rank where 1 is most deprived
        - imd_decile: IMD decile (1-10, 1 = most deprived 10%)

    Note:
        The generated LSOA codes follow the UK standard format starting with 'E' for England,
        followed by 7 digits. The IMD ranks are randomly distributed from 1 to num_lsoas.
        Deciles are calculated based on rank position.

    Example:
        >>> data = generate_deprivation_index_data(num_lsoas=50)
        >>> print(data.head())
          lsoa_code  imd_rank  imd_decile
        0  E01000001        25           3
        1  E01000002         8           1

    """
    if fields_list is None:
        fields_list = [
            "lsoa_code",
            "imd_rank",
            "imd_decile",
        ]

    lsoa_codes = [f"E01{str(i).zfill(5)}" for i in range(1, num_lsoas + 1)]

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
