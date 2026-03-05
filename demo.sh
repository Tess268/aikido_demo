#!/bin/bash

# Start Docker containers
echo "Starting Docker containers..."
cd ./src || { echo "Failed to navigate to src folder. Exiting. Make sure the git repository is cloned or downloaded"; exit 1; }

docker compose up --build -d
if [ $? -ne 0 ]; then
  echo "Docker containers failed to start. Exiting. Make sure Docker Desktop is started or downloaded."
  exit 1
fi

echo "Docker containers are running. The demo can start."

# if Docker failed because something is wrong
echo "Waiting for the containers to be ready..." 
sleep 5

# HTTP requests
checkin_requests=(
  "GET|localhost:5000/checkin|"
  "POST|localhost:5000/checkin|{\"externWagonId\":\"EXT-002\",\"owner\":\"NMBS\",\"email\":\"owner@nmbs.be\",\"repairType\":\"brake-inspection\"}"
  "POST|localhost:5000/checkin|{\"externWagonId\":\"EXT-003\",\"owner\":\"NMBS\",\"email\":\"owner@nmbs.be\",\"repairType\":\"brake-inspection\"}"
  "GET|localhost:5000/checkin/1|"
  "PUT|localhost:5000/tag/1|{\"tag\":\"RFID-123456\"}"
  "PUT|localhost:5000/checkin/1|{\"status\":\"under-repair\",\"trackLocation\":\"repair-hall\"}"
  "PUT|localhost:5000/checkout/1|{\"finalInspectorId\":42}" 
  "GET|localhost:5000/checkin|"
  "DELETE|localhost:5000/cancel-checkin/2|"
)

rfid_requests=(
  "GET|localhost:8001/health|"
  "PUT|localhost:8001/readers/1/config|{\"description\":\"Demo reader in check in zone\",\"enabled\":true,\"rssiThreshold\":50,\"zone\":\"checkin\"}"
  "GET|localhost:8001/readers/1/config|"
  "POST|localhost:8001/scan|{\"tagId\":\"RFID-123456\",\"readerId\":\"1\",\"timestamp\":\"2025-12-07T10:00:00Z\"}"
  "GET|localhost:8001/tags|"
)

# mock implementation
inspection_requests=( 
  "POST|localhost:8000/inspection|{\"wagonId\":\"8\",\"inspectorId\":\"INSP-002\",\"inspectionDate\":\"2025-12-07T08:46:00Z\",\"damageFound\":true,\"damageCategories\":[\"Bodywork\",\"Wheels\"]}"
  "GET|localhost:8000/inspection/5|"
)
# Http requests for TrackAssignment microservice
trackassignment_requests=(
  "POST|localhost:5001/assignTrack|{\"wagonId\":1,\"damageType\":\"paint\"}"
  "GET|localhost:5001/track/1|"
  "POST|localhost:5001/unassignTrack|{\"wagonId\":1}"
  "GET|localhost:5001/track/1|"
)
# RepairLogging mock service
repairlogging_requests=(
  "POST|localhost:5003/repairlog|{\"wagonId\":\"W123\",\"description\":\"Replaced brake pads\",\"status\":\"completed\"}"
  "POST|localhost:5003/repairlog|{\"wagonId\":\"W123\",\"description\":\"Paint touch-up\",\"status\":\"completed\"}"
  "GET|localhost:5003/repairlog/W123|"
)

schedule_requests=(
  "POST|localhost:5002/schedule|{\"wagonId\":1,\"trackId\":3,\"damageType\":\"BrakeShoeWorn\",\"timestamp\":\"2025-12-07T10:00:00\"}"
  "POST|localhost:5002/schedule|{\"wagonId\":2,\"trackId\":4,\"damageType\":\"FrameDamage\",\"timestamp\":\"2025-12-07T11:30:00\"}"
  "GET|localhost:5002/schedule/1|"
  "GET|localhost:5002/schedule/2|"
)

invoice_requests=(
  "POST|localhost:8002/invoices|{\"wagonId\":\"8\",\"repairDetails\":\"Wheels reparation\",\"totalAmount\":350.0,\"status\":\"generated\"}"
  "GET|localhost:8002/invoices|"
  "GET|localhost:8002/invoices/INV-2025-0003|"
  "PUT|localhost:8002/invoices/INV-2025-0003|{\"status\":\"sent\",\"recipient\":\"owner@nmbs.be\"}"
)

notifications_requests=(
  "POST|localhost:8080/notifications|{\"recipient\":\"owner@nmbs.be\",\"message\":\"Wagon 8 status is under-repair.\",\"channel\":\"email\",\"metadata\":{\"wagonId\":\"8\",\"checkinId\":\"1\"}}"
  "GET|localhost:8080/subscriptions"
  "POST|localhost:8080/subscriptions|{\"subscriber\":\"owner@nmbs.be\",\"eventType\":\"wagon-owner-8\",\"channel\":\"email\",\"endpoint\":\"owner@nmbs.be\"}"
  "GET|localhost:8080/subscriptions|"
)


# Send HTTP requests
send_request() {
  local method=$1
  local url=$2
  local data=$3

  echo -e "\nSending $method request to: $url"

  # Execute the HTTP request
  if [ "$method" == "GET" ] || [ "$method" == "DELETE" ]; then
    response=$(curl -s -L -w "\nHTTP_CODE:%{http_code}" -X "$method" \
      "$url")
  else
    response=$(curl -s -L -w "\nHTTP_CODE:%{http_code}" -X "$method" \
      -H "Content-Type: application/json" \
      -d "$data" \
      "$url")
  fi

  # Extract HTTP status code and body
  http_code=$(echo "$response" | grep "HTTP_CODE" | sed 's/HTTP_CODE://')
  body=$(echo "$response" | sed '/HTTP_CODE/d')

  # Display HTTP status code
  echo -e "Response Code: $http_code"

  # Check if the body is valid JSON
  if echo "$body" | jq . >/dev/null 2>&1; then
    echo "Response Body (formatted):"
    echo "$body" | jq
  else
    echo "Response Body (raw):"
    echo "$body"
  fi
}

# Multiple selections
while true; do
  echo -e "\nSelect the microservice you want to test:"
  echo "0. Exit this demo"
  echo "1. Checkin"
  echo "2. Inspection"
  echo "3. TrackAssignment"
  echo "4. RepairLogging"
  echo "5. Repairscheduler"
  echo "6. RFID Reader (only relevant after adding tags through Checkin demo)"
  echo "7. Invoice"
  echo "8. Notifications/Subscriptions"

  read -p "Enter the according number: " service

  case $service in
    0)
      echo "Exiting..."
      break
      ;;
    1)
      selected_requests=("${checkin_requests[@]}")
      ;;
    2)
      selected_requests=("${inspection_requests[@]}")
      ;;
    3)
      selected_requests=("${trackassignment_requests[@]}")
      ;;
    4)
      selected_requests=("${repairlogging_requests[@]}")
      ;;
    5)
      selected_requests=("${schedule_requests[@]}")
      ;;
    6)
      selected_requests=("${rfid_requests[@]}")
      ;;
    7)
      selected_requests=("${invoice_requests[@]}")
      ;;
    8)
      selected_requests=("${notifications_requests[@]}")
      ;;
    *)
      echo "Invalid input. Please try again. Make sure you typed only the according number."
      continue
      ;;
  esac

  # Process selected requests
  for request in "${selected_requests[@]}"; do
    IFS='|' read -r method url data <<< "$request"

    # Send the request
    send_request "$method" "$url" "$data"

    read -n 1 -s -r -p "Press any key to continue with the next request..."
    echo -e "\n"
  done

  echo -e "\nAll requests possible for this selection processed."
done

# Stop Docker containers
echo "Stopping Docker containers..."
docker compose down --volumes
if [ $? -ne 0 ]; then
  echo "Failed to stop Docker containers. Exiting."
  exit 1
fi