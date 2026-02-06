# MovieLens 20M Analysis with Dagster, Python, and DuckDB

## 📖 Overview
This project demonstrates how to build a modern data pipeline using **Dagster**, **Python**, and **DuckDB** to analyze the MovieLens 20M dataset [(grouplens.org in Bing)](https://www.bing.com/search?q="https%3A%2F%2Fgrouplens.org%2Fdatasets%2Fmovielens%2F20m%2F").  
The pipeline ingests, transforms, and visualizes movie ratings data to answer key analytical questions about movies, genres, and rating trends.

## 🎯 Objectives
We explore several questions with regards to movies and genres.

## 🛠️ Tech Stack
- **Dagster**: Orchestration and pipeline management  
- **Python**: Data processing and analysis  
- **DuckDB**: In-process OLAP database for fast analytical queries  
- **Pandas**: Data wrangling and transformations  
- **Matplotlib / Plotly**: Visualization of results  

## 📂 Project Structure
```
├── README.md                    # Project documentation
├── src/movie_reco/              # Dagster pipeline definitions
│   ├── defs
│       ├── assets.py            
│           ├── constants.py     
│           ├── metric.py        # Python metric computation
│           ├── movies.py        # Python transformation
│           ├── staging.py       # Python extraction from kaggle
│       ├── jobs.py              # Dagster jobs
│       ├── resources.py         # Dagster resources
│       ├── schedules.py         # Dagster schedules
│       └── __init__.py
│   ├── definitions.py
├── data/                    
│   ├── staging                  # Raw MovieLens dataset (not included in repo)
│   ├── output                   # Generated plots and charts
```

## 📊 Example Graphs
The pipeline produces the following visualizations:

- **Top Rated Movies**: Bar chart of movies with highest average ratings (≥100 ratings).  
- **Most Popular Movies**: Bar chart of movies with the most ratings.  
- **Hidden Gems**: Scatter plot showing average rating vs. number of ratings.

![Movies](data/output/movie_metric.png)
 
- **Genre Popularity**: Bar chart of rating counts per genre.  
- **Genre Quality**: Bar chart of average ratings per genre.  
- **Time Trends**: Line chart showing average ratings by genre over time.

![Genres](data/output/genre_metric.png)
