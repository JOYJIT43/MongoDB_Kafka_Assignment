from confluent_kafka import DeserializingConsumer
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.serialization import StringDeserializer
import json
import os
from datetime import datetime
from pymongo import MongoClient


conn_string = "mongodb+srv://joyjitdataengineer_db_user:xxe_yyE8KQBnBBU@assignmentcluster.liskfyv.mongodb.net/?appName=AssignmentCluster"

# Connect to MongoDB
client = MongoClient(conn_string)

# Select the database
db = client['mongo_assignment_practice']

# Select the collection
collection = db['delivery_trip_truck_data']


cluster_config = {
    'bootstrap.servers': 'pkc-l7pr2.ap-south-1.aws.confluent.cloud:9092',
    'sasl.mechanisms': 'PLAIN',
    'security.protocol': 'SASL_SSL',
    'sasl.username': 'JUBXTJJ2ADRGRUCM',
    'sasl.password': 'cfltkCMnIjvM+UmYmQ6Pzz2u0f5PomYMh5vtxmo2Uy6lICwYgtD6Ml13ElVn3OeA',
    'group.id': 'group24',
    'auto.offset.reset': 'earliest'
}

# Config to connect to the Schema Registry
SchemaRegistry_config = {
     'url': 'https://psrc-1928ywr.ap-south-1.aws.confluent.cloud',
    'basic.auth.user.info': '{}:{}'.format('2ZY2OVLA5YGMYQBL', 'cfltISKenk0jAq5528bogdEKDrHGbz7LwjyaR4gSvHKN8dK2j61d57D32sMQ1ntQ')
}

# Creating the Schema Registry Client FYI,it expects a Dictionary Object in param
schema_registry_client_obj = SchemaRegistryClient(SchemaRegistry_config)

#This is typically the name of the Schema suffixed with "value" i.e -> {Topic_name}-value"
subject_name = "Mongo_Kafka_Topic-value"
#Here we are getting the latest version of the schema which returns object with many fields like
# Schema_id ,subject, etc etc. out of which we are fetching schema_str
schema_str = SchemaRegistryClient(SchemaRegistry_config).get_latest_version(subject_name).schema.schema_str

data_deserializer = AvroDeserializer(schema_registry_client_obj,schema_str)
#This is String Serializer
key_deserializer = StringDeserializer('utf_8')

# Path to the separate JSON file for each consumer
#Change the numeric suffix before running from different terminals

    
consumer = DeserializingConsumer({**cluster_config,
                                'key.deserializer': key_deserializer,
                                'value.deserializer': data_deserializer
                                })


# Subscribe to the 'retail_data' topic
consumer.subscribe(['Mongo_Kafka_Topic'])

try:
    while True:
        msg = consumer.poll(1.0)

        # it returns None if no Msg  
        if msg is None:
            continue
        elif msg.error():
            print(f'Some Error occured while reading Message {msg.key()} from Partition {msg.partition()} offset {msg.offset()}')
            continue
        else:
            print('Record {} successfully consumed from topic {} partition [{}] at offset {}'.format(msg.key(), msg.topic(), msg.partition(), msg.offset()))
            value = msg.value()
            # Insert a document
            insert_result = collection.insert_one(value)
            print(f"Document inserted with id: {insert_result.inserted_id}")
            print('-----------------------------------------------------------------------------------------------------------')


except KeyboardInterrupt:
    print("Stopping consumer...")
except Exception as e:
    print("Some Exception Occured", e) 

finally:
    consumer.close()
    print("Consumer Closed")