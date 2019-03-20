### ****Lambda Architecture with Kafka, Spark Flume, Hadoop Hdfs and Cassandra in BigData Ecosystem.****


![](https://media.licdn.com/dms/image/C5612AQFbEmyAb8hFCg/article-inline_image-shrink_1500_2232/0?e=1558569600&v=beta&t=HhK43r60bCFmmcwJoq4LfnGRgsxpqW6J5r_E1Zsj0rE)


With the growing need of processing huge data it is eminent that computing at this scale with a real time component, isn’t a piece of cake using simple client-server architecture. The need was to come up with an architecture to handle the massive quantities of data by taking advantage of both batch and stream processing across clusters, with a fault tolerance and delegation in mind. It also required selecting the right set of tools that can handle and cater to such massive data processing. Though, there are several right tools that fits into the Lambda architecture, the most famous combination that exists as of today is Kafka for data ingestion, Apache Spark + Streaming for processing data and Cassandra (NoSQL database) as a persistence layer.

In this article we will be exploring a simple use-case that utilizes all of these technologies and provide a good foundation of end-to-end integration, to get you started with the Lambda Architecture. This architecture can be applied to any domain from FinTech, Health Care, IOT, Banking, Retails, Marketing , Customer Segmentation, Manufacturing, Government etc.

The Big Data Lambda Architecture seeks to provide data engineers and architects with a scalable, fault-tolerant data processing architecture and framework using loosely coupled, distributed systems. At high level, the Lambda Architecture is designed to handle both real-time and historically aggregated batched data in an integrated fashion. It separates the duties of real-time and batch processing so purpose-built engines, processes, and storage can be used for each, while serving and query layers present a unified view of all of the data.

In Big Data Ecosystem, there are six main characteristics that determines data quality. They are as follow:

Accuracy: the degree to which the data correctly describes real world objects.
Completeness: the degree to which the data is not missing.
Consistency: the degree to which the data is presented in the same format.
Timeliness: the degree to which the data is up-to-date.
Accessibility: the degree to which the data is available, or easily and quickly retrievable.
Validity: the degree to which the data is conform to some syntax constraints.
Lambda Architecture tends to address these fundamentals qualities in BigData ecosystem that leverage on two processing layers namely Speed and Batch layers.

Use Case

A large financial Institutions wants to monitor its customers creditcard transactions make analytic insight into the usage of their credit cards. They want to able to spot business opportunities and trends around the huge volume of transaction data around the globe in timely and accurate manner.They want the ability to search and group transactions by credit card, period, merchant, credit card amounts, status and spending patterns of it customers. etc.The aggregated transaction is going to be feed into machine learning workflow for data scientists to build a predictive machine learning model. The data is going to be view in a business intelligent tools such as Power BI or Tableu for top level executive and marketing teams to aid in timely business decision.

The following business requirements of the proposed solution are as follows:

* Roll-up of transactions per merchant in minute,hour.
* Roll-up of transactions per creditcard scheme in hours.
* Roll-up of transactions per country in hours.
* Roll-up report of transactions by card and year.
* Roll-up transactions per merchant in week, month, year.
* Roll-up transactions per country in week, month, year.
* Roll-up transactions per card type in minute, hour, week, month.

Performance SLA: The bank wants an assurance that the work load can handle 1,000 transactions a second with stable latencies. The bank currently handles accounts for over 15,000 merchants and hopes to grow to 500,000 in a year across the globe

**Solution Overview**

![](https://media.licdn.com/dms/image/C5612AQFbEmyAb8hFCg/article-inline_image-shrink_1500_2232/0?e=1558569600&v=beta&t=HhK43r60bCFmmcwJoq4LfnGRgsxpqW6J5r_E1Zsj0rE)

Technology Stack Used

* Apache Spark Streaming and SQL  (data Processing)
* Apache Flume (data ingestion layer to data lake)
* Cassandra (analytic Data Storage)
* Hadoop HDFS (data lake storage)
* Parquet (data compression) 
* Kafka Message Broker  (data Ingest)
* Go and Scala language.

Lamdba Architecure is divided into several layers name. The Lambda Architecture specifies a data store that is immutable. An immutable data store essentially eliminates the update and delete aspects of CRUD, allowing only the creation and reading of data records

**Ingest Layer**: In our ingest layer we use Apache Flume a distributed, reliable, and available system for efficiently collecting, aggregating and moving large amounts of log data from many different sources to a centralized data store. We collecting the all incoming data store in kafka and move into HDFS store as  master and raw data. We will process our batch layer from this historical day. We can perform data analysis for more than 10 years of transaction that is what Hadoop is for built. Below is flume job configuration.

**Speed Layer** : The real-time layer is designed to calculate query results on top of an incoming stream of data. Results, once computed, should be stored in such a manner that they can be queried by downstream applications. Typically the incoming data is ingesting into message broker, in our solution Kafka serves as our message broker due to is throughput and massive scaling, it a natural fit for Big Data solution. Apache Spark Streaming fast and general-purpose cluster computing Spark is written in Scala, but has APIs for Java, Python and R. I prefer Scala over Java because of simplicity programming model and more powerful than Java. It consumes incoming transactions from kafka topic and process the hourly transactions roll up by merchant, country, cardtype etc in real time . The analytic data is store in Cassandra for external consumption service such data service API, machine learning model, and BI tools.

**Batch Layer**: This layer looks at all the data at once and eventually corrects the data in the speed layer. It is the single version of the truth, the trusted layer, where there is usually lots of ETL and a traditional data lake. This layer is built using a predefined schedule, usually once or twice a day, including importing the data currently stored in the stream layer. The layer is divided into pre data processing layer.  and compute view layer. The data is store in HDFS. Hadoop HDFS is distributed file system i.e data nodes scatter across various slaves machine with the Hadoop clusters of machine. It uses slave/master architecture.  In Big data ecosystem the volume of data can be in terabytes, one of the consideration when processing  and designing big data solution  is resources like disk IO, network latency, memory etc. We need to factor all this resources in our design decision. We move our daily transaction data to Parquet storage format for faster retrieval and processing from HDFS file system. Apache Parquet is a free and open-source column-oriented data storage format of the Apache Hadoop ecosystem. The batch layer aggregate transaction daily by merchant , card scheme , country and stored the data analyses into Cassandra. 