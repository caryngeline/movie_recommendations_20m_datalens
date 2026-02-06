import dagster as dg
import os
import kaggle
from movie_reco.defs.assets import constants
from dagster_duckdb import DuckDBResource
import pandas as pd
import re

@dg.asset(
        group_name='staging'
)
def kaggle_file() -> None:
    """
    Fetches the Movielens 20M Dataset from Kaggle
    """

    # Make sure your kaggle.json is in ~/.kaggle/kaggle.json
    # or set the environment variable KAGGLE_CONFIG_DIR to point to its folder.

    # Define dataset and output path
    dataset = "grouplens/movielens-20m-dataset"
    output_dir = constants.KAGGLE_DATASET_PATH

    if os.path.exists(output_dir) == False:
        os.makedirs(output_dir, exist_ok=True)

    # Download dataset
    kaggle.api.dataset_download_files(dataset, path=output_dir, unzip=True)

@dg.asset(
    deps=['kaggle_file'],
    group_name='staging'
)
def file_db(database: DuckDBResource) -> None:
    """
    Loads Kaggle dataset into duckdb database
    """

    # Iterate through all files in kaggle folder
    for dataset in os.listdir(constants.KAGGLE_DATASET_PATH): 
        table_name = dataset.split('.')[0]
        file_path = os.path.join(constants.KAGGLE_DATASET_PATH, dataset)
        file_path_clean = os.path.join(constants.KAGGLE_DATASET_PATH_CLEAN, f'{table_name}_clean.csv')
        
        if os.path.exists(constants.KAGGLE_DATASET_PATH) == False:
            os.makedirs(constants.KAGGLE_DATASET_PATH, exist_ok=True)

        # Load all columns from CSV files to DuckDB database
        query = f"""
                create or replace table {table_name} as (
                    select * from '{file_path}'
                )
                """
        
        try:
            with database.get_connection() as conn:
                conn.execute(query)
                
        except Exception as e:

            if os.path.exists(constants.KAGGLE_DATASET_PATH_CLEAN) == False:
                os.makedirs(constants.KAGGLE_DATASET_PATH_CLEAN, exist_ok=True)

            # On the case of bad row, clean the csv file and try loading the CSV to DuckDB database again
            df = pd.read_csv(file_path, on_bad_lines="skip")
            df.to_csv(file_path_clean, index=False)

            query = f"""
                create or replace table {table_name} as (
                    select * from '{file_path_clean}'
                )
                """

            with database.get_connection() as conn:
                conn.execute(query)
