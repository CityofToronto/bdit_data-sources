r"""
### Monthly Collisions Legacy Pipeline Monitoring DAG
Collisions legacy pipeline is old and fails sometimes. This DAG monitors the collisions.events table to see if any records were added as expected.
Slack messages are sent to report change in number of records by source (CRC or TPS or Unknown).
This DAG runs at 7:30 AM on the second Friday of every month, to ensure it captures updates from CRC and TPS. 

"""

# import libraries
import os
import sys
import logging
import pendulum
from functools import partial
from datetime import datetime, timedelta

from airflow.sdk import dag, task, task_group, Variable
from airflow.providers.common.sql.operators.sql import SQLCheckOperator # added #
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.standard.operators.hitl import ApprovalOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule

try:
    repo_path = os.path.abspath(os.path.dirname(os.path.dirname(os.path.realpath(__file__))))
    sys.path.insert(0, repo_path)
    from dags.dag_owners import owners
    # import custom operators and helper functions
    from bdit_dag_utils.utils.dag_functions import task_fail_slack_alert, send_slack_msg
    from bdit_dag_utils.utils.custom_operators import SQLCheckOperatorWithReturnValue
except:
    raise ImportError("Cannot import DAG helper functions.")

LOGGER = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)

DAG_NAME = 'collisions_monitor_legacy_pipeline'
DAG_OWNERS = owners.get(DAG_NAME, ["Unknown"])

default_args = {'owner': ','.join(DAG_OWNERS),
                'depends_on_past': False,
                'start_date': pendulum.datetime(2026, 10, 19, tz="America/Toronto"),
                'email_on_failure': False,
                'email_on_success': False,
                'retries': 0,
                'retry_delay': timedelta(minutes=5),
                'on_failure_callback': task_fail_slack_alert,
                }

@dag(
    dag_id=DAG_NAME,
    default_args=default_args,
    schedule='30 7 * * 5#2', # 7:30 AM on the second Friday of every month
    catchup=False,
    tags=["collision", ]
)

def collisions_monitor_legacy_pipeline():

    check_tracking_table_exists = SQLCheckOperator(
        # checks if the tracking table exists and if it has at least one row
        
        task_id="check_tracking_table_exists",
        conn_id="collisions_bot",
        sql="""
            SELECT EXISTS (
                SELECT 1
                FROM pg_tables
                WHERE schemaname = 'qchen' 
                AND tablename = 'clp_tracking'
            ) AND EXISTS (
                SELECT 1
                from qchen.clp_tracking
            )
        """
    )


    insert_new_tracking_record = SQLExecuteQueryOperator(
        # inserts a new record into the tracking table, 
        # with run_type as 'scheduled' or 'manual' depending on the dag run's run type
        # updates snapshot_ts and record_count if snapshot_date, run_type, record_src are the same
        #### using built-in Airflow context variable, because the operator has templated fields like parameters

        task_id="insert_new_tracking_record",
        conn_id="collisions_bot",
        sql="""
        INSERT INTO qchen.clp_tracking (
            snapshot_date,
            snapshot_ts,
            run_type,
            record_src,
            record_count
        )
        SELECT
            %(dag_interval_end)s as snapshot_date,
            current_timestamp as snapshot_ts,
            %(dagrun_runtype)s as run_type,
            coalesce(src, 'unk') as record_src,
            count(*) as record_count
        from collisions.events
        where accdate::date >= '2014-01-01'
        group by record_src
        ON CONFLICT (snapshot_date, run_type, record_src)
        DO UPDATE SET
            record_count = EXCLUDED.record_count,
            snapshot_ts  = EXCLUDED.snapshot_ts
        ;
        """,
        parameters={
            "dag_interval_end": "{{ data_interval_end }}", 
            "dagrun_runtype": "{{ dag_run.run_type.value }}"}
    )



    calc_CRC_diff = SQLExecuteQueryOperator(
        # calculates and returns the difference in record_count between the most recent tracking record
        # (created by the DAG task above) and the second most recent tracking record
        # where the run_type is dynamic and record_src is "crc"

        task_id="calc_CRC_diff",
        conn_id="collisions_bot",
        sql="""
        select
        record_count - coalesce(lead(record_count,1) over (order by snapshot_date desc),0) as difference
        from qchen.clp_tracking
        where record_src = 'crc' and run_type = %(dagrun_runtype)s
        limit 1
        ;
        """,
        parameters={"dagrun_runtype": "{{ dag_run.run_type.value }}"},
        do_xcom_push=True,
    )


    calc_TPS_diff = SQLExecuteQueryOperator(
        # calculates and returns the difference in record_count between the most recent tracking record
        # (created by the DAG task above) and the second most recent tracking record
        # where the run_type is dynamic and record_src is "tps"

        task_id="calc_TPS_diff",
        conn_id="collisions_bot",
        sql="""
        select
        record_count - coalesce(lead(record_count,1) over (order by snapshot_date desc),0) as difference
        from qchen.clp_tracking
        where record_src = 'tps' and run_type = %(dagrun_runtype)s
        limit 1
        ;
        """,
        parameters={"dagrun_runtype": "{{ dag_run.run_type.value }}"},
        do_xcom_push=True,
    )


    calc_UNK_diff = SQLExecuteQueryOperator(
        # calculates and returns the difference in record_count between the most recent tracking record
        # (created by the DAG task above) and the second most recent tracking record
        # where the run_type is dynamic and record_src is "unk"

        task_id="calc_UNK_diff",
        conn_id="collisions_bot",
        sql="""
        select
        record_count - coalesce(lead(record_count,1) over (order by snapshot_date desc),0) as difference
        from qchen.clp_tracking
        where record_src = 'unk' and run_type = %(dagrun_runtype)s
        limit 1
        ;
        """,
        parameters={"dagrun_runtype": "{{ dag_run.run_type.value }}"},
        do_xcom_push=True,
    )


    @task
    def summary_message(**context):
        # builds and send the slack message

        # get run type from context
        run_type = context["dag_run"].run_type

        # getting results from XCOM
        crc_pull, tps_pull, unk_pull = context["ti"].xcom_pull(
            task_ids=["calc_CRC_diff", "calc_TPS_diff", "calc_UNK_diff"]
        )

        # because the SQL results are lists of tuples, need to unpackage them
        crc_result = crc_pull[0][0]
        tps_result = tps_pull[0][0]
        unk_result = unk_pull[0][0]


        # status logic
        if crc_result < 100 or tps_result < 100 or unk_result > 0:
            status = ":red_circle: Warning!"
        elif crc_result < 1000 or tps_result < 500:
            status = ":large_yellow_circle: Check!"
        else:
            status = ":large_green_circle: Pass!"

        # send slack msg
        send_slack_msg(
            context=context,
            msg=f"""
*Collisions Legacy Pipeline Monitoring* :pipe::eyes_curious:
Source: collisions.events
Run Type: {run_type}
Status: {status}

*Change Summary*
New CRC records: {crc_result}
New TPS records: {tps_result}
New UNK records: {unk_result}
            """,
            include_header=True,
            include_owners=True,
        )


    check_tracking_table_exists >> insert_new_tracking_record >> [calc_CRC_diff, calc_TPS_diff, calc_UNK_diff] >> summary_message()

collisions_monitor_legacy_pipeline()