import dagster as dg
from dagster_duckdb import DuckDBResource
import pandas as pd
import matplotlib.pyplot as plt
from movie_reco.defs.assets import constants
import base64
import os


@dg.asset(
        deps = ['movie', 'movie_ratings', 'obt']
)
def movie_metrics(database: DuckDBResource) -> dg.MaterializeResult:
    """
    1 **Top Rated Movies**: Which movies have the highest average rating (with at least 100 ratings to avoid bias)?
    2 **Most Popular Movies**: Which movies received the most ratings overall?
    3 **Hidden Gems**: Which movies have high average ratings but relatively few ratings (underrated favorites)?
    
    :param context: Description
    :type context: dg.AssetExecutionContext
    :return: Description
    :rtype: MaterializeResult
    """

    if os.path.exists(constants.DATA_OUTPUT_PATH) == False:
            os.mkdir(constants.DATA_OUTPUT_PATH)

    # 'Which movies have the highest average rating (with at least 100 ratings to avoid bias)?'
    query1 = """
            select movieId, title, users, avg_rating from obt
            where users > 100
            order by avg_rating desc
            limit 10
            """
    
    # 'Which movies received the most ratings overall?'
    query2 = """
            select movieId, title, users from obt
            order by users desc
            limit 10
            """
    
    # 'Which movies have high average ratings but relatively few ratings (underrated favorites)?'
    query3 = """
            select movieId, title, users, avg_rating from obt
            where users > 100
            order by users asc, avg_rating desc
            """
    
    with database.get_connection() as conn:
        df1 = conn.execute(query1).fetch_df().copy()
        df2 = conn.execute(query2).fetch_df().copy()
        df3 = conn.execute(query3).fetch_df().copy()

    result1 = (df1.loc[df1['users'] > 100, ['movieId', 'title', 'users', 'avg_rating']]
              .sort_values(by='avg_rating', ascending=False)
              .head(10)
            )

    result2 = (df2.sort_values(by='users', ascending=False).head(10))

    result3 = (df3.loc[df3['users'] > 100, ['movieId', 'title', 'users', 'avg_rating']]
               .sort_values(by=['users', 'avg_rating'], ascending=[True, False])
            )

    # Create figure with 3 subplots
    fig, axes = plt.subplots(1, 3, figsize=(18, 6))

    colors = plt.cm.Pastel1(range(len(df1))) # pick colors from colormap

    bars = axes[0].barh(df1['title'], df1['avg_rating'], color = colors) # '#D9BDE3'
    axes[0].set_xlabel("Average Rating")
    axes[0].set_ylabel("Movie")
    axes[0].set_title("Top Rated Movies (≥100 ratings)")
    axes[0].bar_label(bars,label_type='center', color='#7D68AD', fontsize = 8)

    bars = axes[1].bar(df2['title'], df2['users'], color = colors) # '#CCE2CB'
    axes[1].tick_params(axis = 'x', rotation=90)
    axes[1].set_ylabel("Number of Ratings")
    axes[1].set_title("Most Popular Movies")
    axes[1].bar_label(bars, label_type='center', color='#7D68AD', fontsize = 8)

    axes[2].scatter(df3['users'], df3['avg_rating'], c = df3['avg_rating'], cmap = 'cool')
    # axes[2].colorbar(label='Average Rating')
    axes[2].set_xlabel("Number of Ratings")
    axes[2].set_ylabel("Average Rating")
    axes[2].set_title("Hidden Gems")
    # Threshold lines 
    axes[2].axvline(100, color="#9AB7D3", linestyle="--") 
    axes[2].axhline(4.0, color="#9AB7D3", linestyle="--")
    # Annotate Top 5 Movies
    # for i, row in df3.head(5).iterrows(): 
    #     axes[2].annotate( row['movieId'], (row['users'], row['avg_rating']), textcoords="offset points", xytext=(5,5+i), fontsize=8 )
    #     i += 1

    for i, row in df3.head(5).iterrows():
        axes[2].scatter(row['users'], row['avg_rating'], c=row['avg_rating'], cmap='spring', s=80, label=row['movieId'])

    axes[2].legend(title="Top 5 Underrated Movies", loc="lower right", fontsize = 8)

    # Save the image
    plt.tight_layout()
    # plt.colorbar()
    plt.savefig(constants.MOVIE_METRICS_PLOT, format="png", bbox_inches="tight")
    plt.close(fig)

    with open(constants.MOVIE_METRICS_PLOT, 'rb') as file:
        image_data = file.read()
    
    base64_data = base64.b64encode(image_data).decode('utf-8')
    md_content = f"![Image](data:image/jpeg;base64,{base64_data})"

    return dg.MaterializeResult(
        metadata = {
            'preview': dg.MetadataValue.md(md_content)
        }
    )

@dg.asset(
        deps = ['movie', 'movie_ratings', 'obt']
)
def genre_metrics(database: DuckDBResource) -> dg.MaterializeResult:
    """
    1 **Genre Popularity**: Which genres have the most ratings?
    2 **Genre Quality**: Which genres have the highest average ratings?
    3 **Time Trends**: How do ratings for genres change over time (e.g., are Sci-Fi movies rated higher in recent years)?
    
    :param context: Description
    :type context: dg.AssetExecutionContext
    :return: Description
    :rtype: MaterializeResult
    """

    if os.path.exists(constants.DATA_OUTPUT_PATH) == False:
            os.mkdir(constants.DATA_OUTPUT_PATH)

    with database.get_connection() as conn:
        df = conn.execute("select * from obt").fetch_df().copy()

    # Since genre columns are separated, melt is used to be able to aggregate using the genre
    genrecols = ('genre1', 'genre2', 'genre3', 'genre4', 'genre5', 'genre6', 'genre7', 'genre8', 'genre9', 'genre10')
    melted_df = df.melt(id_vars=['movieId', 'year', 'users', 'avg_rating'], value_vars=genrecols, ignore_index=True, var_name='GenreColumn', value_name='genre')
    # Remove rows where the genre is 0 (which means null)
    melted_df = melted_df.loc[(melted_df['genre'] != '0')]
    melted_df = melted_df.loc[(melted_df['genre'] != '(no genres listed)')]

    # 'Which genres have the most ratings?'
    df1 = melted_df
    df1 = df1.groupby(by=['genre'], as_index=False).aggregate({'users' : 'sum'}).sort_values(by=['users'], ignore_index=True, ascending=False)
    
    # 'Which genres have the highest average ratings?'
    df2 = melted_df.loc[melted_df['users'] > 100]
    df2 = df2.groupby(by=['genre'], as_index=False).aggregate({'avg_rating' : 'mean'}).sort_values(by=['avg_rating'], ignore_index=True, ascending=False)
    df2['avg_rating'] = df2['avg_rating'].round(2)

    # 'How do ratings for genres change over time (e.g., are Sci-Fi movies rated higher in recent years)?'
    df3 = melted_df
    df3 = df3.groupby(by=['genre', 'year'], as_index=False).aggregate({'avg_rating' : 'mean'}).sort_values(by=['year', 'genre'], ignore_index=True, ascending=True)
    df3['avg_rating'] = df3['avg_rating'].round(2)

    print(df3.head(100))

    fig, axes = plt.subplots(2, 2, figsize=(30, 18))
    colors = plt.cm.tab20c(range(len(df1))) # pick colors from colormap

    bars = axes[0, 0].barh(df1['genre'], df1['users'], align='center', color=colors)
    axes[0, 0].set_xlabel('Genres')
    axes[0, 0].set_ylabel('Number of Ratings')
    axes[0, 0].set_title('Genre Popularity')
    axes[0, 0].bar_label(bars, label_type='center', color='#7D68AD', fontsize = 8)

    colors = plt.cm.tab20c(range(len(df2))) # pick colors from colormap
    bars = axes[0, 1].barh(df2['genre'], df2['avg_rating'], color=colors)
    axes[0, 1].set_xlabel('Genres')
    axes[0, 1].set_ylabel('Average Rating')
    axes[0, 1].set_title('Genre Quality')
    axes[0, 1].bar_label(bars, label_type='center', color='#7D68AD', fontsize = 8)

    for genre in df3['genre'].unique():
        genre_data = df3[df3['genre'] == genre]
        axes[1, 0].plot(genre_data['year'], genre_data['avg_rating'], label=genre)
    
    axes[1, 0].set_xlabel('Year')
    axes[1, 0].set_ylabel('Average Rating')
    axes[1, 0].set_title('Line chart of Time Trends')
    axes[1, 0].legend(title='Genre')

    heatmap_data = df3.pivot(index='genre', columns='year', values='avg_rating')
    axes[1, 1].imshow(heatmap_data, cmap='viridis')
    axes[1, 1].set_xlabel('Year')
    axes[1, 1].set_ylabel('Genre')
    axes[1, 1].set_title('Heatmap of Time Trends')

    plt.tight_layout()
    plt.savefig(constants.GENRE_METRICS_PLOT, format='png', bbox_inches='tight')
    plt.close(fig)

    with open(constants.GENRE_METRICS_PLOT, 'rb') as file:
        image_data = file.read()
    
    base64_data = base64.b64encode(image_data).decode('utf-8')
    md_content = f"![Image](data:image/jpeg;base64,{base64_data})"

    return dg.MaterializeResult(
        metadata = {
            'preview': dg.MetadataValue.md(md_content)
        }
    )

    
