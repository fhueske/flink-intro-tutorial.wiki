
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

Check that Flink is up by checking its WebUI at [localhost:8081](http://localhost:8081).

### What Does the Environment Do?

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

## Demo #3 - Savepoints & Application Maintenance


## Demo #4 - Event-Time & Processing-Time

