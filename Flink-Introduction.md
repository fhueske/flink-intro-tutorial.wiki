
## Introduction to Apache Flink

In this session, you'll learn what Apache Flink is and which use cases it addresses. 

We mix a lecture-style presentation with interactive demos that you can run yourself. The demos are done in a Docker-based, sandboxed environment that is easy to start and stop. The demo environment provides a Flink cluster to play around with Flink and its features. It is based on [Flink's operations playground](https://ci.apache.org/projects/flink/flink-docs-stable/getting-started/docker-playgrounds/flink-operations-playground.html).

We'll interrupt the presentation a few times for demos that show different features of Flink. 

----
**You should have prepared the tutorial environment at this point.**<br>
If you haven't done this yet, please do it now by following the [preparation instructions](./preparations).

----

The [presentation slides](https://docs.google.com/presentation/d/12-75wXK50LX-QXim2Dt4_b92ikLKFCEwt6PJ1CBiQjY) are available online.


## Starting the Demo Environment

Start a command-line and enter the directory of the tutorial (`flink-intro-tutorial`). 

Change into the operations playground folder and start the Docker playground.

```
$ cd operations-playground
$ docker-compose up -d
```

If you run `docker-compose ps` you should get the following output:

```
$ docker-compose ps
                    Name                                  Command               State                   Ports                
-----------------------------------------------------------------------------------------------------------------------------
operations-playground_clickevent-generator_1   /docker-entrypoint.sh java ...   Up       6123/tcp, 8081/tcp                  
operations-playground_client_1                 /docker-entrypoint.sh flin ...   Exit 0                                       
operations-playground_jobmanager_1             /docker-entrypoint.sh jobm ...   Up       6123/tcp, 0.0.0.0:8081->8081/tcp    
operations-playground_kafka_1                  start-kafka.sh                   Up       0.0.0.0:9094->9094/tcp              
operations-playground_taskmanager_1            /docker-entrypoint.sh task ...   Up       6123/tcp, 8081/tcp                  
operations-playground_zookeeper_1              /bin/sh -c /usr/sbin/sshd  ...   Up       2181/tcp, 22/tcp, 2888/tcp, 3888/tcp
```

It shows that the environment consists of six Docker containers:

Two containers for the Flink cluster:
* `jobmanager_1` is the master node of the Flink cluster. Every Flink cluster is coordinated by a JobManager.
* `taskmanager_1` is a worker node of the Flink cluster. A Flink cluster may have one or more TaskManagers to which the JobManager distributes tasks to execute.

Two containers for a Kafka cluster:
* `kafka_1` is a Kafka broker.
* `zookeeper_1` is required by Kafka for distributed coordination.

Two containers for the demo environment:
* `clickevent-generator_1` is a container that runs a data generator, which pushes events to a Kafka topic.
* `client_1` is a container that submitted a job to the Flink JobManager and terminated afterwards (hence, its state of `Exit 0`). The job is reading the generated from the Kafka topic, performing a computation, and writing the result to a second Kafka topic. We'll discuss the job in more detail later.

The following figure visualizes how the containers interact with each other:

%%%%% IMAGE %%%%%

We leave the environment running during the presentation and tap into it for the demos. If you need to stop the containers run

```
docker-compose down
```

## Demo #1 - Data Stream Applications

This demo shows what a Flink stream processing application looks like and it runs.

* Open the WebUI ([localhost:8081](http://localhost:8081)) in a browser.

* Click on the "Click Event Count" job in the "Running Job List". You will see a visualization of a the "Click Event Count" job. The table at the bottom shows basic statistics about the individual operators of the job.

%%%%% SCREENSHOT %%%%%%%

* The job reads JSON-encoded records from a Kafka topic `input`. There is a simple data generator running that pushes data into that Kafka topic. Run the following command to see what is written into the topic.

```
$ docker-compose exec kafka kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic input
{"timestamp":"01-01-1970 01:10:53:160","page":"/index"}
{"timestamp":"01-01-1970 01:10:53:160","page":"/shop"}
{"timestamp":"01-01-1970 01:10:53:160","page":"/jobs"}
{"timestamp":"01-01-1970 01:10:53:160","page":"/about"}
{"timestamp":"01-01-1970 01:10:53:160","page":"/news"}
{"timestamp":"01-01-1970 01:10:53:175","page":"/help"}
{"timestamp":"01-01-1970 01:10:53:175","page":"/index"}
{"timestamp":"01-01-1970 01:10:53:175","page":"/shop"}
{"timestamp":"01-01-1970 01:10:53:175","page":"/jobs"}
```

The data represents simple clickstream for a website. The records have two fields, a timestamp of when the click happened and the page that was accessed.

* The Flink job counts how often each page is accessed every 15 seconds. It consists of the following four operators that are chained after each other:

  * *"ClickEvent Source"* reads the JSON records from the `input` Kafka topic, parses them, and emits them as Java `ClickEvent` POJOs.
  * *"Timestamps/Watermarks"* receives the `ClickEvent` POJOs, assigns event-time timestamps to the records, and generates watermarks (we will discuss this later). The records (with assigned timestamps) and watermarks are forwarded to the next operator.
  * *"ClickEvent Counter"* partitions the `ClickEvent` records by page, groups them in windows of 15 seconds, and counts the number of records per window and page. It emits the results as `ClickEventStatistics` POJOs.
  * *"ClickEventStatistics Sink"* receives the records, encodes them as JSON strings, and writes those back to a Kafka topic `output`.

* Check the Kafka output topic

```
$ docker-compose exec kafka kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic output
{"windowStart":"01-01-1970 01:17:15:000","windowEnd":"01-01-1970 01:17:30:000","page":"/shop","count":1000}
{"windowStart":"01-01-1970 01:17:15:000","windowEnd":"01-01-1970 01:17:30:000","page":"/index","count":1000}
{"windowStart":"01-01-1970 01:17:15:000","windowEnd":"01-01-1970 01:17:30:000","page":"/news","count":1000}
{"windowStart":"01-01-1970 01:17:15:000","windowEnd":"01-01-1970 01:17:30:000","page":"/about","count":1000}
{"windowStart":"01-01-1970 01:17:15:000","windowEnd":"01-01-1970 01:17:30:000","page":"/help","count":1000}
{"windowStart":"01-01-1970 01:17:15:000","windowEnd":"01-01-1970 01:17:30:000","page":"/jobs","count":1000}
{"windowStart":"01-01-1970 01:17:30:000","windowEnd":"01-01-1970 01:17:45:000","page":"/index","count":1000}
```

Every 15 seconds, the click counts for all six pages are written to Kafka. The data generator produces data such that there are always 1000 records per page and 15 seconds.

The Flink job runs continuously and does not stop to compute page click statistics until it is stopped.

## Demo #2 - Stateful Applications, Checkpoints & Failure Recovery

In this demo we're going to explore Flink's checkpointing mechanism and failure recovery features. We start observing how Flink takes checkpoints of a running job and later observe how Flink recovers the job after we triggered a failure.

### Observing Checkpointing

The "Click Event Count" job is configured to take a checkpoint of its state every second. You can check the progress of Flink's checkpoints in the WebUI. Enter the job details view and click on the "Checkpoints" tab at the top of the page.

%%%% SCREENSHOT %%%%

The Checkpoints overview page shows details about the last completed checkpoint. 

%%%%% SCREENSHOT %%%%

The overview also shows the total size of the checkpoint and the size of each operator's checkpointed state. 
* The source operator checkpoints the current reading of the Kafka partitions that it consumes from. 
* The timestamps/watermarks operator is stateless and hence does not checkpoint any data. 
* The ClickEvent Counter operator is a window operator which keeps the current count per window and page as state.
* The sink operator checkpoints some metadata to ensure the consistency of the output data.

As you see, the checkpointed data is very small. That's because the click events processed by the job are only for six pages and for each page one counter needs to be kept in state.

You can also check the progress of checkpoints in your filesystem. The Flink cluster (and Docker environment) is configured to use the filesystem of your machine as persistent volume and write checkpoints to the `./operations-playground/checkpoints` folder.

The `checkpoints` folder contains for each running job a folder that is named like the ID of the job.

```
$ ls -lh checkpoints
total 4,0K
drwxr-xr-x 5 root root 4,0K Okt  1 16:40 2c86e5e212a0b56470b593416448d125
```

The subfolder contains the checkpoint data of the job:

```
$ ls -l checkpoints/2c86e5e212a0b56470b593416448d125
total 12K
drwxr-xr-x 2 root root 4,0K Okt  1 16:40 chk-17069
drwxr-xr-x 2 root root 4,0K Okt  1 10:45 shared
drwxr-xr-x 2 root root 4,0K Okt  1 10:45 taskowned
```

The `chk-17069` folder contains the data of the 17069's checkpoint of the job. When you repeatedly list the content of the `checkpoints/<jobid>` folder, you'll see how the name of the checkpoint folder changes and the checkpoint number increases. Since Flink takes a new checkpoint every second, every second a new folder is created. Folders of outdated checkpoints are automatically removed by Flink.

### Observing Failure Recovery

Flink's recovery mechanism ensures that the state of an application is consistent in case of a failure. Moreover, some sinks also support to emit data with exactly-once guarantees. 

Let's see how Flink recovers a job after we introduced a failure. As a first step, let's observe the output for the job first. Open a new terminal, change into the `operations-playground` folder, call the following command and let it run.

```
$ docker-compose exec kafka kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic output
```

Next, let's introduce a failure by killing the Flink worker container. Open a terminal, change into the `operations-playground` folder, and call

```
$ docker-compose kill taskmanager
```

to kill the worker container.

Open the [WebUI](http://localhost:8081) and check what is happening to the job. It might take a few seconds until the Flink master notices that the worker process is lost. Once that happens, the master will cancel the running job and immediately resubmit it for recovery. However, since there are no more worker processes around that could start executing the tasks of the restarted job, the states remain in the `SCHEDULED` state, which is indicated by the purple colored square. 

In order to successfully restart the job, we need to add a worker process to our cluster. We can do that by running the following command

```
docker-compose up -d taskmanager
```

After submitting the command, the new worker process will connect to the master. Once the new resources become available, the master will submit the tasks of the restarted job for execution to the worker. Finally, all tasks of the job switch to the `RUNNING` state and continue processing events. 

**Note** In most production environments, a resource manager like Kubernetes, YARN, or Mesos will take care of automatically restarting failed worker processes. Hence recovery typically does not involve manual intervention and is fully automatic.

Since all states of the application, including Kafka reading offsets and counters were reset to a consistent point, the output of the job remain correct. When you check the output of the Kafka `output` topic, you will see that all counts are exactly `1000` proving that no record got lost and none got counted twice.


## Demo #3 - Savepoints & Application Maintenance

In addition to periodic checkpoints, you can also manually take a savepoint from a running application. Both, checkpoints and savepoints, are consistent snapshots of the state of an application. However, checkpoints are exclusively used for fault-tolerance and savepoints can be used for various operational tasks, including starting a bugfixed version of an application, migrating an application to a different cluster, or scaling an application up or down. Let's see in this demo how that works.

### Taking a Savepoint

A savepoint can be triggered via Flink's REST API or CLI client. Here we use the CLI client, which is located inside the Flink Docker container and can be invoked via the `docker-compose` command. 

The following command takes a savepoint from the job that is identified by the `<job-id>` and immediately stops it. You can find the `<job-id>` in the WebUI.

```
$ docker-compose run --no-deps client flink stop <job-id>
Suspending job "<job-id>" with a savepoint.
Savepoint completed. Path: <savepoint-path>
```

Flink is configured to store savepoints to the container-local path `/tmp/savepoints` which is mounted to the `./operations-playground/savepoints` folder of your machine. The data of the savepoint should be located in this folder.

### Starting a Job from a Savepoint

We took a savepoint and stopped the job. You could use this savepoint to do a bunch of interesting things. However to keep things simple, we just restart the job with a different parallelism.

The CLI command to start the job is a bit lengthy.

```
docker-compose run --no-deps client flink run -p 4 -s <savepoint-path> \
  -d /opt/ClickCountJob.jar \
  --bootstrap.servers kafka:9092 --checkpointing --event-time
```

The command contains the new parallelism (`4`), the path to the savepoint (`/tmp/savepoints/...`), the path to the job's JAR file (which is located in the client container), and job-specific parameters.

When you check the WebUI you should find the new job. However, its tasks won't be not running yet. The reason is that due to the higher job parallelism, the Flink cluster does not have enough resources to execute all tasks of the job. We can fix that by simply starting a second worker container.

```
docker-compose scale taskmanager=2
```

Once the new TaskManager process registered itself at the JobManager, the tasks of the job get assigned to the workers and the job starts processing. You can check again the results of the job by subscribing to the `output` Kafka topic.

## Demo #4 - Event-Time & Processing-Time

The job that we've played with so far was working with event-time semantics. This means, the 15-second click counts were computed based on the timestamps of the click events. If you check the input of the job, you'll see that the timestamps of the click events are dated back to January 1st, 1970 (begin of epoch time). 

```
$ docker-compose exec kafka kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic input
{"timestamp":"01-01-1970 01:10:53:160","page":"/index"}
{"timestamp":"01-01-1970 01:10:53:160","page":"/shop"}
{"timestamp":"01-01-1970 01:10:53:160","page":"/jobs"}
{"timestamp":"01-01-1970 01:10:53:160","page":"/about"}
{"timestamp":"01-01-1970 01:10:53:160","page":"/news"}
{"timestamp":"01-01-1970 01:10:53:175","page":"/help"}
{"timestamp":"01-01-1970 01:10:53:175","page":"/index"}
{"timestamp":"01-01-1970 01:10:53:175","page":"/shop"}
{"timestamp":"01-01-1970 01:10:53:175","page":"/jobs"}
```

Now let's see what happens if we run the same job with processing-time semantics instead of event-time semantics. 

First, we start observing the output of the currently running event-time job to be able to compare it against the output of the processing-time job.

```
$ docker-compose exec kafka kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic output
```

Let's wait for some output to arrive before cancelling the running job via the WebUI. The "Cancel Job" button is on the top right of the job overview page.

Finally, we start a new job with processing-time semantics, by passing different arguments to the program (note, switching from event-time to processing-time is a specific feature of the demo job, not a general Flink feature).

```
$ docker-compose run --no-deps client flink run -p 2 -d /opt/ClickCountJob.jar --bootstrap.servers kafka:9092 --checkpointing
```

If you look closely, you'll find that we dropped the `--event-time` argument from the job parameters which configured the job with event-time semantics.



* When comparing the output of the jobs, you can notice a few things:
  * Window counts are not exactly 1000 anymore
  * The timestamps of the windows reflect the current time (of your machine) and not the time in the data
  * The count of the first window might be very different than 1000. This has two reasons: 1) the 15 second windows are aligned to the full hour. The job quickly ingests all events that got buffered in Kafka while the job was down.

If you had taken a savepoint of the first job and submitted the processing-time job twice from the same point, you would have received different results. This little demo showed that processing-time jobs are non-deterministic and not suited to process historic data.