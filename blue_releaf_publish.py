import boto3
import json
import time
import csv
import os
import threading
from botocore.exceptions import ClientError

REGION = "ap-south-1"
AWS_TOPIC_TEMPLATE = "bluereleaf/sensor/data"
iot_client = boto3.client('iot-data', region_name=REGION)

# Robot configurations - map each robot to its CSV file
ROBOTS = {
    1: {"csv_file": "network_100.csv", "device_id": "blue-releaf-robot-1"},
    2: {"csv_file": "sensor_quality_100.csv", "device_id": "blue-releaf-robot-2"},
    3: {"csv_file": "operation_status_100.csv", "device_id": "blue-releaf-robot-3"}
}

def publish_to_aws(robot_id, payload):
    try:
        topic = AWS_TOPIC_TEMPLATE.format(robot_id)
        iot_client.publish(
            topic=topic,
            qos=1,
            payload=json.dumps(payload)
        )
        print(f"✓ [Robot {robot_id}] Published to AWS IoT: {payload['timestamp']}")
    except ClientError as e:
        print(f"✗ [Robot {robot_id}] AWS IoT Error: {e}")

def save_to_local_json(robot_id, payload):
    json_file = f"latest_sensor_data_robot_{robot_id}.json"
    try:
        # Delete old file first
        if os.path.exists(json_file):
            os.remove(json_file)
        with open(json_file, 'w') as f:
            json.dump(payload, f, indent=2)
        print(f"✓ [Robot {robot_id}] Saved latest to {json_file}")
    except Exception as e:
        print(f"✗ [Robot {robot_id}] Error saving JSON: {e}")

def append_to_json_log(robot_id, payload):
    log_file = f"sensor_data_log_robot_{robot_id}.json"
    try:
        try:
            with open(log_file, 'r') as f:
                data = json.load(f)
        except (FileNotFoundError, json.JSONDecodeError):
            data = []
        data.append(payload)
        with open(log_file, 'w') as f:
            json.dump(data, f, indent=2)
        print(f"✓ [Robot {robot_id}] Appended to {log_file}")
    except Exception as e:
        print(f"✗ [Robot {robot_id}] Error appending to log: {e}")

def process_robot(robot_id, csv_file, device_id):
    print(f"{'='*50}")
    print(f"Starting Robot {robot_id} Publisher")
    print(f"CSV: {csv_file}")
    print(f"Device ID: {device_id}")
    print(f"{'='*50}")

    # Clean old files
    for file in [f"latest_sensor_data_robot{robot_id}.json", f"sensor_data_log_robot_{robot_id}.json"]:
        if os.path.exists(_file):
            os.remove(_file)
            print(f" - Deleted old {_file}")

    try:
        with open(csv_file, 'r') as file:
            csv_reader = csv.DictReader(file)
            all_rows = list(csv_reader)
            print(f"Loaded {len(all_rows)} rows from {csv_file}")
            
            for idx, row in enumerate(all_rows):
                print(f"[Robot {robot_id}] Row {idx+1}: {row['Timestamp']} | Lat={row['GPS_Latitude']} Lon={row['GPS_Longitude']} Voltage={row['Voltage']}V")

                payload = {
                    "device_id": device_id,
                    "robot_id": robot_id,
                    "timestamp": row['Timestamp'],
                    "gps": {
                        "latitude": float(row['GPS_Latitude']),
                        "longitude": float(row['GPS_Longitude']),
                        "altitude": float(row['GPS_Altitude'])
                    },
                    "sensors": {
                        "depth_ultrasonic_1": float(row['Depth_Ultrasonic_1']),
                        "depth_ultrasonic_2": float(row['Depth_Ultrasonic_2']),
                        "gyro_pitch": float(row['Gyro_Pitch']),
                        "gyro_roll": float(row['Gyro_Roll']),
                        "gyro_yaw": float(row['Gyro_Yaw']),
                        "voltage": float(row['Voltage']),
                        "weed_count": int(row['Weed_Detection_Count']),
                        "camera_quality": row['Camera_Quality']
                    }
                }

                sensors = payload["sensors"]
                if sensors["voltage"] < 11.5:
                    payload['status'] = "Warning: Low Battery"
                    payload['alert'] = "⚡ Dock for recharge."
                elif sensors["camera_quality"] != "clear":
                    payload['status'] = "Warning: Camera Error"
                    payload['alert'] = "📷 Check camera hardware."
                elif abs(sensors["gyro_pitch"]) > 30:
                    payload['status'] = "Danger: Robot Tilted"
                    payload['alert'] = "🤖 Manual check required."
                else:
                    payload['status'] = "Healthy"
                    payload['alert'] = ""

                publish_to_aws(robot_id, payload)
                save_to_local_json(robot_id, payload)
                append_to_json_log(robot_id, payload)
                time.sleep(2)

        print(f"✓ [Robot {robot_id}] All data published successfully!")
    except FileNotFoundError:
        print(f"✗ [Robot {robot_id}] CSV file '{csv_file}' not found!")
    except Exception as e:
        print(f"✗ [Robot {robot_id}] Unexpected error: {e}")

# Main execution - run all robots in parallel using threads
if _name_ == "_main_":
    threads = []
    
    print("" + "="*60)
    print("Blue ReLeaf Multi-Robot IoT Data Publisher")
    print("="*60)
    
    # Create thread for each robot
    for robot_id, config in ROBOTS.items():
        thread = threading.Thread(
            target=process_robot,
            args=(robot_id, config["csv_file"], config["device_id"])
        )
        threads.append(thread)
        thread.start()
    
    # Wait for all threads to complete
    for thread in threads:
        thread.join()
    
    print("" + "="*60)
    print("✓ All robots finished publishing!")
    print("="*60)