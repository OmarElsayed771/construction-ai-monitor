import cv2
import numpy as np
import json
from ultralytics import YOLO
from datetime import datetime
from confluent_kafka import Producer

# --- CONFIGURATION & GLOBALS ---
# stats format: {id: {"total_active_seconds": 0, "total_idle_seconds": 0, "last_update": time, "class": str}}
stats = {} 
p = Producer({'bootstrap.servers': 'localhost:29092'})

def generate_payload(frame_id, obj_id, obj_class, state, activity, motion_src, stats_entry, video_timestamp_ms):
    """Generates the specific JSON schema required by the technical assessment."""
    
    # Calculate timestamp in HH:MM:SS.mmm format
    seconds = (video_timestamp_ms / 1000) % 60
    minutes = (video_timestamp_ms / (1000 * 60)) % 60
    hours = (video_timestamp_ms / (1000 * 60 * 60)) % 24
    timestamp_str = f"{int(hours):02}:{int(minutes):02}:{seconds:06.3f}"

    total_tracked = stats_entry["total_active_seconds"] + stats_entry["total_idle_seconds"]
    util_percent = (stats_entry["total_active_seconds"] / total_tracked * 100) if total_tracked > 0 else 0

    return {
        "frame_id": frame_id,
        "equipment_id": f"EX-{obj_id:03}",
        "equipment_class": obj_class,
        "timestamp": timestamp_str,
        "utilization": {
            "current_state": state,
            "current_activity": activity,
            "motion_source": motion_src
        },
        "time_analytics": {
            "total_tracked_seconds": round(total_tracked, 1),
            "total_active_seconds": round(stats_entry["total_active_seconds"], 1),
            "total_idle_seconds": round(stats_entry["total_idle_seconds"], 1),
            "utilization_percent": round(util_percent, 1)
        }
    }

# --- INITIALIZATION ---
model = YOLO('yolov8n.pt')
cap = cv2.VideoCapture("cv_service/construction_site.mp4")

# Parameters for Lucas-Kanade Sparse Flow
lk_params = dict(winSize=(15, 15), maxLevel=2, 
                 criteria=(cv2.TERM_CRITERIA_EPS | cv2.TERM_CRITERIA_COUNT, 10, 0.03))

# Initialize first frame for GMC
ret, prev_frame = cap.read()
if not ret:
    print("Error: Could not read video.")
    exit()
prev_gray = cv2.cvtColor(prev_frame, cv2.COLOR_BGR2GRAY)

# --- MAIN PROCESSING LOOP ---
while cap.isOpened():
    ret, frame = cap.read()
    if not ret: break
    
    curr_gray = cv2.cvtColor(frame, cv2.COLOR_BGR2GRAY)
    frame_id = int(cap.get(cv2.CAP_PROP_POS_FRAMES))
    video_msec = cap.get(cv2.CAP_PROP_POS_MSEC)

    # STEP 1: Global Motion Compensation (GMC)
    # Detects if the camera is panning/tilting to avoid false motion detection
    prev_pts = cv2.goodFeaturesToTrack(prev_gray, maxCorners=100, qualityLevel=0.3, minDistance=7)
    camera_dx, camera_dy = 0, 0
    if prev_pts is not None:
        curr_pts, flow_status, _ = cv2.calcOpticalFlowPyrLK(prev_gray, curr_gray, prev_pts, None, **lk_params)
        movement = curr_pts[flow_status==1] - prev_pts[flow_status==1]
        if len(movement) > 0:
            camera_dx, camera_dy = np.median(movement, axis=0)

    # STEP 2: YOLO Tracking
    # persist=True maintains ID across frames
    results = model.track(frame, persist=True, conf=0.3, verbose=False)
    
    if results[0].boxes.id is not None:
        boxes = results[0].boxes.xyxy.cpu().numpy()
        ids = results[0].boxes.id.cpu().numpy().astype(int)
        classes = results[0].boxes.cls.cpu().numpy().astype(int)
        
        for box, obj_id, cls_idx in zip(boxes, ids, classes):
            x1, y1, x2, y2 = map(int, box)
            obj_class = model.names[cls_idx]
            
            # Initialize stats for new IDs to prevent KeyError
            if obj_id not in stats:
                stats[obj_id] = {
                    "total_active_seconds": 0.0,
                    "total_idle_seconds": 0.0,
                    "last_update": datetime.now(),
                    "class": obj_class
                }

            # Local Motion Analysis (Articulated Motion)
            roi_gray = prev_gray[y1:y2, x1:x2]
            obj_pts = cv2.goodFeaturesToTrack(roi_gray, maxCorners=20, qualityLevel=0.3, minDistance=5)
            
            current_state = "INACTIVE"
            current_activity = "WAITING"
            motion_src = "none"

            if obj_pts is not None:
                obj_pts[:, 0, 0] += x1
                obj_pts[:, 0, 1] += y1
                next_obj_pts, flow_status, _ = cv2.calcOpticalFlowPyrLK(prev_gray, curr_gray, obj_pts, None, **lk_params)
                
                # Calculate motion vectors relative to camera movement
                vectors = next_obj_pts[flow_status==1] - obj_pts[flow_status==1]
                true_motion = np.linalg.norm(vectors - [camera_dx, camera_dy], axis=1)
                # print("Vectos shape: ",vectors.shape)
                
                if len(true_motion) > 0:
                    # 90th percentile captures the fastest moving part (e.g., the arm)
                    active_score = np.percentile(true_motion, 90)

                    if active_score > 0.6:
                        current_state = "ACTIVE"
                        motion_src = "arm_only"
                        
                        # Heuristic Activity Classification
                        avg_v = np.mean(vectors[:, 1]) # Vertical movement
                        if abs(avg_v) > 0.5:
                            current_activity = "DIGGING"
                        else:
                            current_activity = "SWINGING/LOADING"

            # STEP 3: Time Analytics Update
            now = datetime.now()
            elapsed = (now - stats[obj_id]["last_update"]).total_seconds()
            if current_state == "ACTIVE":
                stats[obj_id]["total_active_seconds"] += elapsed
            else:
                stats[obj_id]["total_idle_seconds"] += elapsed
            stats[obj_id]["last_update"] = now

            # STEP 4: Payload Generation
            payload = generate_payload(frame_id, obj_id, obj_class, current_state, 
                                      current_activity, motion_src, stats[obj_id], video_msec)
            
            # For debugging: print one payload per machine per second
            if frame_id % 30 == 0:
                print(json.dumps(payload, indent=2))
                p.produce('equipment_stats', json.dumps(payload).encode('utf-8'))
                p.flush()

            # Visualizations
            color = (0, 255, 0) if current_state == "ACTIVE" else (0, 0, 255)
            cv2.rectangle(frame, (x1, y1), (x2, y2), color, 2)
            cv2.putText(frame, f"ID:{obj_id} {current_activity}", (x1, y1-10), 
                        cv2.FONT_HERSHEY_SIMPLEX, 0.5, color, 2)

    # Cleanup and Display
    prev_gray = curr_gray.copy()
    cv2.imshow("Construction Monitoring Pipeline", cv2.resize(frame, (1280, 720)))
    if cv2.waitKey(1) & 0xFF == ord('q'): break

cap.release()
cv2.destroyAllWindows()