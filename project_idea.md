An external system submits job using HTTP

Request generated in JSON format

API will 

&#x09;validate the request and Generate a unique Job ID 

&#x09;return the job id and status to the client 

&#x09;persist the job in PostgreSQL



{Try different scheduling and compare performance}

FIFO Scheduling

Priority Scheduling

Priority based execution + aging 

&#x09;P base = P base + a \* T wait

&#x09;a = aging rate



How are jobs assigned? 

1\. Scheduler pushed jobs to worker

2\. Workers pull available jobs 

Use 2nd as a busy worker never requests more work. 

Naturally provides backpressure

The database can coordinate job using PostgreSQL transaction and SELECT ... FOR UPDATE SKIP LOCKED. --> 

This ensures no two workers claim same job. 



Storage: 

PostgreSQL - Source of Truth 

Redis - Coordination and Transition 



One process can be executed by n workers concurrently 



What if a worker crashes and job fails: Lease based execution and failure recovery 

1\. Heartbeats : at regular intervals. 

2\. Lease : Lease given for x time, needs to be renewed. If not renewed, we can assume job failed. 

3\. Failure recovery : a component identifies a job is failed if lease is not renewed and it can do following things : 

&#x09;Requeue the job. 

&#x09;Increment retry counter

&#x09;Mark exhausted job as failed 

&#x09;record failure reason 



Retry and Dead later queue 



At-least-once execution 



DAG - As some jobs can execute independently while others need to wait for others 



if a dependent job fails, what happens to the related job?

Define policy 

&#x09;A failed dependency causes downstream job to be FAILED or SKIPPED

Later --> can introduce configurable failure policies



Monitoring and Observability 

Answers needed: 

&#x09;How many jobs are pending? 

&#x09;How many are running? 

&#x09;How many have failed? 

&#x09;Which workers are currently busy / free

&#x09;What is avg execution time? 



Metrics

&#x09;Job throughput

&#x09;Queue Waiting time 

&#x09;Execution Latency 

&#x09;Success Rate 

&#x09;Retry rate

&#x09;Worker Utilization 

&#x09;Queue Depth 



Prometheus and Grafana for this 





Final project specification



**ForgeFlow**

Distributed Workflow \& Job Execution Engine



Objective: Build a reliable distributed infrastructure system for asynchronous job execution and dependency-driven workflow orchestration.



Primary language: Go

Database: PostgreSQL

Coordination: Redis

Deployment: Docker

Monitoring: Prometheus + Grafana



Target: Backend engineering, distributed systems and infrastructure engineering.



Core capabilities

\- Persistent job execution

\- Concurrent worker pool

\- Priority scheduling and aging

\- Worker heartbeats and crash recovery

\- Retry policies and DLQ

\- Idempotency

\- DAG workflow orchestration

\- Distributed coordination

\- Benchmarking and observability





