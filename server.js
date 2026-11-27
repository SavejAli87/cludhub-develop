// Multi-session WebRTC Signaling Server with live device presence & routed SDP/ICE
const WebSocket = require('ws');
const crypto = require('crypto');

const PORT = process.env.PORT || 8080;
const wss = new WebSocket.Server({ port: PORT });

// code -> { host: WebSocket | null, controllers: Map<clientId, WebSocket>, lastControllerId: string | null }
const rooms = new Map();

// code -> Set<WebSocket> (controllers watching online/offline status of this code)
const statusSubscribers = new Map();

function send(ws, obj) {
    if (ws && ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify(obj));
    }
}

function isHostOnline(code) {
    const room = rooms.get(code);
    return !!(room && room.host && room.host.readyState === WebSocket.OPEN);
}

function broadcastDeviceStatus(code, online) {
    const subs = statusSubscribers.get(code);
    if (!subs) return;
    for (const subWs of subs) {
        if (subWs.readyState === WebSocket.OPEN) {
            send(subWs, { type: 'device-status', code, online });
        }
    }
}

function removeControllerFromRoom(ws, code) {
    if (!code || !rooms.has(code)) return;
    const room = rooms.get(code);
    if (room.controllers.delete(ws.clientId)) {
        console.log(`[Signaling] controller ${ws.clientId} left room: ${code}`);
        if (room.lastControllerId === ws.clientId) {
            room.lastControllerId = room.controllers.size > 0
                ? [...room.controllers.keys()].pop()
                : null;
        }
        if (room.host && room.host.readyState === WebSocket.OPEN) {
            send(room.host, { type: 'peer-left', code, peerId: ws.clientId });
        }
    }
    if (!room.host && room.controllers.size === 0) {
        rooms.delete(code);
    }
}

function removeHostFromRoom(ws, code) {
    if (!code || !rooms.has(code)) return;
    const room = rooms.get(code);
    if (room.host === ws) {
        room.host = null;
        console.log(`[Signaling] host removed from room: ${code}`);
        for (const ctrlWs of room.controllers.values()) {
            send(ctrlWs, { type: 'peer-left', code });
        }
        broadcastDeviceStatus(code, false);
    }
    if (!room.host && room.controllers.size === 0) {
        rooms.delete(code);
    }
}

wss.on('connection', (ws) => {
    ws.clientId = crypto.randomUUID();
    ws.isAlive = true;
    ws.hostedCode = null;
    ws.joinedRooms = new Set();      // rooms joined as controller
    ws.subscribedCodes = new Set();  // saved device codes watched for online status

    ws.on('pong', () => {
        ws.isAlive = true;
    });

    ws.on('message', (raw) => {
        let msg;
        try {
            msg = JSON.parse(raw);
        } catch {
            return;
        }

        // 1. Subscribe to live online/offline status of saved devices
        if (msg.type === 'subscribe-devices' && Array.isArray(msg.codes)) {
            for (const oldCode of ws.subscribedCodes) {
                const set = statusSubscribers.get(oldCode);
                if (set) {
                    set.delete(ws);
                    if (set.size === 0) statusSubscribers.delete(oldCode);
                }
            }
            ws.subscribedCodes.clear();

            const statuses = {};
            for (const rawCode of msg.codes) {
                const code = String(rawCode).trim();
                if (!code) continue;
                ws.subscribedCodes.add(code);
                if (!statusSubscribers.has(code)) {
                    statusSubscribers.set(code, new Set());
                }
                statusSubscribers.get(code).add(ws);
                statuses[code] = isHostOnline(code);
            }
            send(ws, { type: 'devices-status-bulk', statuses });
            return;
        }

        // 2. Leave a specific room (or all rooms if no code given)
        if (msg.type === 'leave') {
            if (msg.role === 'host') {
                removeHostFromRoom(ws, msg.code || ws.hostedCode);
                ws.hostedCode = null;
            } else if (msg.code) {
                removeControllerFromRoom(ws, msg.code);
                ws.joinedRooms.delete(msg.code);
            } else {
                for (const c of ws.joinedRooms) removeControllerFromRoom(ws, c);
                ws.joinedRooms.clear();
            }
            return;
        }

        // 3. Join room (Host OR Controller)
        if (msg.type === 'join' || msg.type === 'register-host') {
            const { code, role } = msg;
            if (!code || !role) return;

            if (!rooms.has(code)) {
                rooms.set(code, { host: null, controllers: new Map(), lastControllerId: null });
            }
            const room = rooms.get(code);

            if (role === 'host') {
                if (ws.hostedCode && ws.hostedCode !== code) {
                    removeHostFromRoom(ws, ws.hostedCode);
                }
                if (room.host && room.host !== ws && room.host.readyState === WebSocket.OPEN) {
                    console.log(`[Signaling] Replacing existing host socket in room: ${code}`);
                    room.host.terminate();
                }
                room.host = ws;
                ws.hostedCode = code;
                console.log(`[Signaling] host joined room: ${code}`);
                broadcastDeviceStatus(code, true);

                for (const [ctrlId, ctrlWs] of room.controllers.entries()) {
                    if (ctrlWs.readyState === WebSocket.OPEN) {
                        room.lastControllerId = ctrlId;
                        send(room.host, { type: 'peer-joined', code, peerId: ctrlId });
                        send(ctrlWs, { type: 'peer-joined', code, peerId: ctrlId });
                    }
                }
            } else {
                room.controllers.set(ws.clientId, ws);
                room.lastControllerId = ws.clientId;
                ws.joinedRooms.add(code);
                console.log(`[Signaling] controller ${ws.clientId} joined room: ${code} (active rooms: ${ws.joinedRooms.size})`);

                if (room.host && room.host.readyState === WebSocket.OPEN) {
                    send(room.host, { type: 'peer-joined', code, peerId: ws.clientId });
                    send(ws, { type: 'peer-joined', code, peerId: ws.clientId });
                } else {
                    send(ws, { type: 'error', code, message: 'Host is offline' });
                }
            }
            return;
        }

        // 4. Relay SDP / ICE Candidates
        const code = msg.code || ws.hostedCode || (ws.joinedRooms.size === 1 ? [...ws.joinedRooms][0] : null);
        if (!code || !rooms.has(code)) return;
        const room = rooms.get(code);

        if (ws.hostedCode === code) {
            // Host -> Controller: route to targetId, or lastControllerId, or the only connected controller
            const targetId = msg.targetId || room.lastControllerId;
            const target = (targetId && room.controllers.get(targetId))
                || [...room.controllers.values()].pop();
            if (target && target.readyState === WebSocket.OPEN) {
                send(target, { ...msg, code });
            }
        } else if (room.controllers.has(ws.clientId)) {
            // Controller -> Host: update lastControllerId so host's immediate reply routes back here
            room.lastControllerId = ws.clientId;
            if (room.host && room.host.readyState === WebSocket.OPEN) {
                send(room.host, { ...msg, code, fromId: ws.clientId });
            }
        }
    });

    const cleanupAll = () => {
        if (ws.hostedCode) {
            removeHostFromRoom(ws, ws.hostedCode);
            ws.hostedCode = null;
        }
        for (const c of ws.joinedRooms) {
            removeControllerFromRoom(ws, c);
        }
        ws.joinedRooms.clear();

        for (const c of ws.subscribedCodes) {
            const set = statusSubscribers.get(c);
            if (set) {
                set.delete(ws);
                if (set.size === 0) statusSubscribers.delete(c);
            }
        }
        ws.subscribedCodes.clear();
    };

    ws.on('close', cleanupAll);
    ws.on('error', cleanupAll);
});

const heartbeatInterval = setInterval(() => {
    wss.clients.forEach((ws) => {
        if (ws.isAlive === false) return ws.terminate();
        ws.isAlive = false;
        ws.ping();
    });
}, 15000);

wss.on('close', () => clearInterval(heartbeatInterval));
console.log(`Multi-session signaling server listening on port ${PORT}`);