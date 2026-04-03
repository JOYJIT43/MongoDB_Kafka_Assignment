from confluent_kafka import SerializingProducer
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.serialization import StringSerializer
import pandas as pd
import time


def delivery_report(err, msg):

    if err is not None:
        print("Delivery failed for record {}: {}".format(msg.key(), err))
        return
    print('Record {} successfully produced to {} [{}] at offset {}'.format(
        msg.key(), msg.topic(), msg.partition(), msg.offset()))
    print("Data successfully published to Kafka")



kafka_cluster_config = {
   'bootstrap.servers': 'pkc-l7pr2.ap-south-1.aws.confluent.cloud:9092',
    'sasl.mechanisms': 'PLAIN',
    'security.protocol': 'SASL_SSL',
    'sasl.username': 'JUBXTJJ2ADRGRUCM',
    'sasl.password': 'cfltkCMnIjvM+UmYmQ6Pzz2u0f5PomYMh5vtxmo2Uy6lICwYgtD6Ml13ElVn3OeA'
}

SchemaRegistry_config = {
     'url': 'https://psrc-1928ywr.ap-south-1.aws.confluent.cloud',
    'basic.auth.user.info': '{}:{}'.format('2ZY2OVLA5YGMYQBL', 'cfltISKenk0jAq5528bogdEKDrHGbz7LwjyaR4gSvHKN8dK2j61d57D32sMQ1ntQ')
}


schema_registry_client_obj = SchemaRegistryClient(SchemaRegistry_config)
#This is typically the name of the Topic suffixed with "-value" i.e -> {Topic_name}-value"
subject_name = "Mongo_Kafka_Topic-value"
#Here we are getting the latest version of the schema which returns object with many fields like
# Schema_id ,subject, etc etc. out of which we are fetching schema_str
schema_str = SchemaRegistryClient(SchemaRegistry_config).get_latest_version(subject_name).schema.schema_str

#This is Value Serializer
data_serializer = AvroSerializer(schema_registry_client_obj,schema_str)
#This is String Serializer
key_serializer = StringSerializer('utf_8')

producer = SerializingProducer({**kafka_cluster_config,
                                "key.serializer" : key_serializer,
                                "value.serializer" : data_serializer})


try:
    df = pd.read_csv("modified.csv")
except FileNotFoundError:
    print("Error reading the file")



    
df = df.astype(object)
df = df.where(pd.notnull(df), None)

df.rename(columns={
    "Market/Regular": "Market_Regular",
    "Material Shipped": "Material_Shipped"
}, inplace=True)


df['Driver_MobileNo'] = df['Driver_MobileNo'].apply(
    lambda x: str(int(x)) if x is not None else None
)
df["TRANSPORTATION_DISTANCE_IN_KM"] = (
    df["TRANSPORTATION_DISTANCE_IN_KM"]
    .astype(str)
    .str.extract(r'(\d+)', expand=False)   #
)

df["TRANSPORTATION_DISTANCE_IN_KM"] = pd.to_numeric(
    df["TRANSPORTATION_DISTANCE_IN_KM"],
    errors="coerce"
).astype("Int64")

df["Minimum_kms_to_be_covered_in_a_day"] = (
    pd.to_numeric(df["Minimum_kms_to_be_covered_in_a_day"], errors="coerce")
    .astype("Int64")
)
df.columns = df.columns.str.strip()

df.rename(columns={
    "Market/Regular": "Market_Regular",
    "Material Shipped": "Material_Shipped"
}, inplace=True)

last_read = 0
try:
    with open("checkpoint.txt", "r") as f:
        last_read = int(f.read().strip())
except FileNotFoundError:
    print("No checkpoint file found. Starting from the beginning.")

last_saved_id = last_read 
try:
    for row_dict in df.to_dict(orient="records"):
        
        if(last_read !=0 and row_dict['row_id'] <= last_read):
            continue
        print("PROCESSING:", row_dict['row_id'])
   
        producer.produce(
            topic="Mongo_Kafka_Topic",
            key=str(row_dict.get("BookingID")),   # choose a unique column as key
            value=row_dict,                     # full row as dict
            on_delivery=delivery_report
        )
         
        producer.poll(1.0)
        last_saved_id = row_dict['row_id']
  

except KeyboardInterrupt:
    print("Interrupted by user! Saving checkpoint...")
  
except Exception as e:
        print(f"Error producing message: {e}")


finally:
    print("""Stopping producer...
          INSIDE FINALLY BLOCK
          """)
    with open("checkpoint.txt", "w") as f:
        f.write(str(last_saved_id))  
    producer.flush()




