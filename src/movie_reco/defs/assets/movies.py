import dagster as dg
import os
import kaggle
from movie_reco.defs.assets import constants
from dagster_duckdb import DuckDBResource
import pandas as pd
import re

@dg.asset(
    deps = ['file_db'],
    group_name = 'transforming' 
)
def movies(database: DuckDBResource) -> None:
    """
    Clean the movie table to separate the Year and Genre columns
    
    :param database: Description
    :type database: DuckDBResource
    """

    query = """
            select * from movie
            """
    
    with database.get_connection() as conn:
        dfm = conn.execute(query).fetch_df().copy()

    # Extract the year of the movie from title
    ss = dfm['title'].str.extract(r'\((\d{4})\)')
    dfm['year'] = ss.astype('object')

    # Extract all genres from genres column, separate into each columns
    gen = dfm['genres'].str.split(pat='|', expand=True).fillna(0)
    gen.columns = ['genre1', 'genre2', 'genre3', 'genre4', 'genre5', 'genre6', 'genre7', 'genre8', 'genre9', 'genre10']
    cols = gen.columns
    gen[cols] = gen[cols].astype('category')
    ss1 = gen.copy()
    cat_columns = ss1.select_dtypes(['category']).columns

    ss1[cat_columns] = ss1[cat_columns].apply(lambda x: x.cat.codes)
    ss1['genre_count'] = ss1[cols].gt(0).sum(axis=1)

    # Count the number of genres for each movie
    dfm['genre_count'] = ss1['genre_count']
    dfm[cols] = gen[cols]
    
    # Set dtypes of all columns into string or int64
    dfm = dfm.astype({'title' : 'string', 'genres' : 'string'})
    dfm[cols] = dfm[cols].astype('string')
    dfm['genre_count'] = dfm['genre_count'].astype('int64')

    # Load the new table into the DuckDB database
    with database.get_connection() as conn:
        conn.execute("create or replace table movie_clean as (select movieId, title, year, genre_count, genre1, genre2, genre3, genre4, genre5, genre6, genre7, genre8, genre9, genre10 from dfm)")

    num_rows = len(dfm)

    return dg.MaterializeResult(
        metadata= {
            'Number of records' : dg.MetadataValue.int(num_rows)
        }
    )
        
@dg.asset(
    deps = ['file_db', 'movies'],
    group_name='transforming'
)
def movie_ratings(database: DuckDBResource) -> None:
    """
    Creates a fact table for movies with average ratings
    """

    # Get average rating, count of users of each movie
    # Aggregate using python instead of SQL
    with database.get_connection() as conn:
        rating = conn.execute('select * from rating').fetch_df()

    # SELECT movieId, COUNT(userId) AS users, SUM(rating) / COUNT(userId) AS avg_rating

    aggregate = (
        rating.groupby('movieId', as_index=False).aggregate({
            'userId' : 'count',
            'rating' : 'mean',

        })
        .rename(columns={'userId' : 'users', 'rating' : 'avg_rating'})
    )
    result = aggregate
    
    result['movieId'] = result['movieId'].astype(int)
    result['users'] = result['users'].astype(int)
    result['avg_rating'] = result['avg_rating'].round(2).astype(float)
    result = result.sort_values(by = 'users', ascending=False, ignore_index=True)

    with database.get_connection() as conn:
        conn.execute('create or replace table movie_agg_rating as (select * from result)')

@dg.asset(
    deps = ['file_db', 'movies', 'movie_ratings'],
    group_name='transforming'
)
def obt(database: DuckDBResource) -> None:

    joinquery = """
            create or replace table obt as (
                select m.*, mr.users, mr.avg_rating from movie_clean as m 
                left join movie_agg_rating as mr on m.movieId = mr.movieId
            )
            """
    
    with database.get_connection() as conn:
        conn.execute(joinquery)


