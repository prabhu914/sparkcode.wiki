package org.tcs.kafka.basic

import org.apache.spark.SparkConf
import org.apache.spark.streaming.{Seconds, StreamingContext}
import org.apache.spark.streaming.StreamingContext._
import java.net.InetAddress
import org.apache.spark.storage.StorageLevel
import kafka.serializer.StringDecoder
import org.apache.log4j.Logger
import org.apache.log4j.Level
import java.util.HashMap
import org.apache.spark.streaming.kafka.KafkaUtils
//import kafka.clients.producer.{KafkaProducer, ProducerConfig, ProducerRecord} 
import org.apache.spark.streaming.kafka._

object kafkaintegration {
  
   Logger.getLogger("org").setLevel(Level.OFF);
    Logger.getLogger("akka").setLevel(Level.OFF);
  def main(args: Array[String]) {
   /* if (args.length < 4) {
      System.err.println("Usage: kafkaintegration <hostname> <port> <master-ip>")
      System.exit(1)
    }*/
   val sparkConf = new SparkConf().setAppName("kafkaintegration") 
  val ssc = new StreamingContext(sparkConf, Seconds(10))
 
// hostname:port for Kafka brokers, not Zookeeper
val kafkaParams = Map("metadata.broker.list" -> "10.138.89.89:9092")
 System.out.print("ji this is topic")
val topics = Set("test1")
/*     val offsetRanges = Array(
      OffsetRange("sometopic", 0, 110, 220),
      OffsetRange("sometopic", 1, 100, 313),
      OffsetRange("anothertopic", 0, 456, 789)
    ) 
 
    val rdd = KafkaUtils.createRDD[String, String, StringDecoder, StringDecoder](
      ssc, kafkaParams, offsetRanges)*/
val stream = KafkaUtils.createDirectStream[String, String, StringDecoder, StringDecoder](
  ssc, kafkaParams, topics)
 stream.print()
  //---------------------------word count.................
/*  val Array(zkQuorum, group, topics, numThreads) = args
        
    //  ssc.checkpoint("checkpoint")

      val topicMap = topics.split(" ").map((_, numThreads.toInt)).toMap
      System.out.print("ji this is topic", topicMap)
      val lines = KafkaUtils.createStream(ssc, zkQuorum, group, topicMap).map(_._2)
      lines.print()
      val words = lines.flatMap(_.split(" "))
      words.print()
   /*   val wordCounts = words.map(x => (x, 1L))
         .reduceByKeyAndWindow(_ + _, _ - _, Seconds(30), Seconds(10), 2)
      wordCounts.print() */ */
  
  
  
  ssc.start()
    ssc.awaitTermination()
}
}

