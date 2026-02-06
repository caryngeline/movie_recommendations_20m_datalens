from typing import Union

import dagster as dg
from movie_reco.defs.jobs import staging_job
from movie_reco.defs.jobs import transforming_job
from movie_reco.defs.jobs import movie_metric_job
from movie_reco.defs.jobs import genre_metric_job

staging_job_schedule = dg.ScheduleDefinition(job=staging_job, cron_schedule='0 0 1 1 *')
transforming_job_schedule = dg.ScheduleDefinition(job=transforming_job, cron_schedule='0 0 1 1 *')
movie_metric_job_schedule = dg.ScheduleDefinition(job=movie_metric_job, cron_schedule='0 0 1 1 *')
genre_metric_job_schedule = dg.ScheduleDefinition(job=genre_metric_job, cron_schedule='0 0 1 1 *')
