
import json
import os
import logging

from dotenv import load_dotenv
from azure.eventhub import EventHubProducerClient, EventData

from ride_generator import generate_uber_ride_confirmation

load_dotenv()

# Logging configuration
logging.basicConfig(level=logging.INFO)

# Azure Event Hub configuration
CONNECTION_STR = os.getenv("EVENTHUB_CONNECTION_STRING")
EVENTHUB_NAME = os.getenv("EVENTHUB_NAME")


def send_rides(number_of_rides=10):

    producer = EventHubProducerClient.from_connection_string(
        conn_str=CONNECTION_STR,
        eventhub_name=EVENTHUB_NAME
    )

    try:
        event_data_batch = producer.create_batch()

        for _ in range(number_of_rides):

            # Generate a new ride
            ride = generate_uber_ride_confirmation()

            # Convert Python dictionary to JSON
            ride_json = json.dumps(ride)

            # Create EventData
            event = EventData(ride_json)

            # Add event to batch
            try:
                event_data_batch.add(event)

            except ValueError:
                # Send current batch if it is full
                producer.send_batch(event_data_batch)

                logging.info("Batch sent")

                # Create a new batch
                event_data_batch = producer.create_batch()
                event_data_batch.add(event)

        # Send remaining events
        if len(event_data_batch) > 0:
            producer.send_batch(event_data_batch)

        logging.info(f"Successfully sent {number_of_rides} rides")

    finally:
        producer.close()


if __name__ == "__main__":
    send_rides(10)
