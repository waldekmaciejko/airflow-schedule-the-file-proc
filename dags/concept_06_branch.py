from airflow.sdk import dag, task

@dag
def branch():

    @task
    def a():
        return 1
    
    @task.branch
    def b(val: int):
       if val == 1:
           return ['equal_1', 'run_if_1']
       return 'different_than_1'       
    
    @task
    def equal_1(val: int):
        pass

    @task
    def different_than_1():
        pass

    @task
    def run_if_1(val: int):
        pass

    val = a()
    b(val) >> [equal_1(val), run_if_1(val), different_than_1()]
        

branch()