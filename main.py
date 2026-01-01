from flask import Flask, render_template, request, send_from_directory, jsonify, Response
import os, uuid, random, json, time, queue, threading
from datetime import datetime

app = Flask(__name__)
app.config['SECRET_KEY'] = 'secret'
app.config['UPLOAD_FOLDER'] = 'uploads'
connected_users = {} 
lock = threading.Lock()

ALLOWED_EXTENSIONS = {'png', 'jpg', 'jpeg', 'gif', 'mp4', 'webm', 'mov'}

def broadcast(msg, exclude=None):
    with lock:
        for uid, data in list(connected_users.items()):
            if exclude and uid == exclude: continue
            try: data['queue'].put(msg, block=False)
            except: pass

def send_to(uid, msg):
    with lock:
        if uid in connected_users:
            try: connected_users[uid]['queue'].put(msg, block=False)
            except: pass

@app.route('/') 
def index(): return render_template('claude.html')

@app.route('/uploads/<f>') 
def uploaded_file(f): return send_from_directory(app.config['UPLOAD_FOLDER'], f)

@app.route('/upload', methods=['POST'])
def upload():
    f = request.files.get('file')
    if f and '.' in f.filename and f.filename.rsplit('.', 1)[1].lower() in ALLOWED_EXTENSIONS:
        ext = f.filename.rsplit('.', 1)[1].lower()
        fname = f"{uuid.uuid4()}.{ext}"
        f.save(os.path.join(app.config['UPLOAD_FOLDER'], fname))
        return jsonify({'url': f"/uploads/{fname}"})
    return jsonify({'error': 'Invalid'}), 400

@app.route('/api/connect', methods=['POST'])
def connect():
    uid = str(uuid.uuid4())
    name = request.form.get('username', f"User{random.randint(10,99)}")
    # Default UI Avatar
    avatar = f"https://ui-avatars.com/api/?name={name}&background=6366f1&color=fff&size=128&bold=true"
    
    if 'avatar' in request.files:
        f = request.files['avatar']
        if f and f.filename:
            fname = f"av_{uid}.{f.filename.rsplit('.', 1)[1]}"
            f.save(os.path.join(app.config['UPLOAD_FOLDER'], fname))
            avatar = f"/uploads/{fname}"

    with lock: connected_users[uid] = {'username': name, 'avatar': avatar, 'queue': queue.Queue()}
    return jsonify({'user_id': uid, 'username': name, 'avatar': avatar})

@app.route('/api/events/<uid>')
def events(uid):
    def stream():
        with lock:
            if uid not in connected_users: return
            users = [{'user_id': u, 'username': d['username'], 'avatar': d['avatar']} for u,d in connected_users.items()]
            q = connected_users[uid]['queue']
            me = connected_users[uid]
        
        yield f"data: {json.dumps({'type':'connected'})}\n\n"
        yield f"data: {json.dumps({'type':'user_list', 'users': users})}\n\n"
        broadcast({'type':'user_joined', 'user_id': uid, 'username': me['username'], 'avatar': me['avatar']}, exclude=uid)
        broadcast({'type':'user_list', 'users': users + [{'user_id': uid, 'username': me['username'], 'avatar': me['avatar']}]})

        try:
            while True:
                try: yield f"data: {json.dumps(q.get(timeout=20))}\n\n"
                except queue.Empty: yield f"data: {json.dumps({'type':'keepalive'})}\n\n"
        except GeneratorExit:
            with lock:
                if uid in connected_users:
                    del connected_users[uid]
                    rem_users = [{'user_id': u, 'username': d['username'], 'avatar': d['avatar']} for u,d in connected_users.items()]
                    broadcast({'type':'user_left', 'user_id': uid})
                    broadcast({'type':'user_list', 'users': rem_users})

    return Response(stream(), mimetype='text/event-stream')

@app.route('/api/message', methods=['POST'])
def msg():
    d = request.json
    uid = d.get('user_id')
    if uid not in connected_users: return jsonify({'error': 'User gone'}), 404
    
    sender = connected_users[uid]
    payload = {**d, 'username': sender['username'], 'avatar': sender['avatar'], 'from_user_id': uid}
    
    if d['type'] == 'global_message': broadcast(payload)
    elif d['type'] == 'private_message': 
        send_to(d['to_user_id'], payload)
        send_to(uid, payload)
    else: # WebRTC
        send_to(d['to_user_id'], payload)
        
    return jsonify({'ok': True})

if __name__ == '__main__':
    os.makedirs(app.config['UPLOAD_FOLDER'], exist_ok=True)
    # 0.0.0.0 is crucial for Render/Cloud deployment
    app.run(host='0.0.0.0', port=5000, threaded=True)