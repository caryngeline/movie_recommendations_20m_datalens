import dagster as dg

staging = dg.AssetSelection.groups('staging')
staging_job = dg.define_asset_job(name='staging_job', selection=staging)

transforming = dg.AssetSelection.groups('transforming')
transforming_job = dg.define_asset_job(name='transforming_job', selection=transforming)

movie_metric = dg.AssetSelection.assets(['movie_metrics'])
movie_metric_job = dg.define_asset_job(name='movie_metric_job', selection=movie_metric)

genre_metric = dg.AssetSelection.assets(['genre_metrics'])
genre_metric_job = dg.define_asset_job(name='genre_metric_job', selection=genre_metric)
