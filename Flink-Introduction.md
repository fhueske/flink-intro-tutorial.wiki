
## What is this session about?

## Starting the Docker Playground

At this point, you should have prepared the tutorial environment. If you haven't done so yet, please do it now by following the [preparation instructions](./preparations).

Start a command-line and enter the directory of the tutorial (`flink-intro-tutorial`). 

Change into the operations playground folder and start the Docker playground.

```
$ cd operations-playground
$ docker-compose up -d
```

Check that Flink is up by checking its WebUI at [localhost:8081](http://localhost:8081).

We keep the playground running and will tap into it during the introduction presentation for a couple of demos.

## Introduction to Apache Flink

* [Presentation slides](https://docs.google.com/presentation/d/12-75wXK50LX-QXim2Dt4_b92ikLKFCEwt6PJ1CBiQjY)

### Demo #1 - Data Stream Applications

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

### Demo #2 - Stateful Applications, Checkpoints & Failure Recovery

### Demo #3 - Savepoints & Application Maintenance


### Demo #4 - Event-Time & Processing-Time

