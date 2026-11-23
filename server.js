// Minimal WebRTC Signaling Server with clean room teardown, leave handling, and heartbeat.
const WebSocket = require('ws');

const PORT = process.env.PORT || 8080;
const wss = new WebSocket.Server({ port: PORT });

// Active rooms mapped by pairing code:
// code -> { host: WebSocket | null, controller: WebSocket | null }
const rooms = new Map();

function send(ws, obj) {
    if (ws && ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify(obj));
    }
}

function otherRole(role) {
    return role === 'host' ? 'controller' : 'host';
}

function cleanupClientFromRoom(ws, code, role) {
    if (!code || !role || !rooms.has(code)) return;

    const room = rooms.get(code);
    if (room[role] === ws) {
        room[role] = null;
        console.log(`[Signaling] ${role} removed from room: ${code}`);

        // Notify the remaining peer that the other side disconnected
        const peer = room[otherRole(role)];
        if (peer && peer.readyState === WebSocket.OPEN) {
            send(peer, { type: 'peer-left' });
        }
    }

    // Delete the room completely once both host and controller are gone
    if (!room.host && !room.controller) {
        rooms.delete(code);
        console.log(`[Signaling] Room deleted: ${code}`);
    }
}

wss.on('connection', (ws) => {
    let joinedCode = null;
    let joinedRole = null;
    ws.isAlive = true;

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

        // Handle explicit room leave sent by client before disconnect/switch
        if (msg.type === 'leave') {
            cleanupClientFromRoom(ws, joinedCode || msg.code, joinedRole || msg.role);
            joinedCode = null;
            joinedRole = null;
            return;
        }

        // Handle room join / host registration
        if (msg.type === 'join' || msg.type === 'register-host') {
            const { code, role } = msg;
            if (!code || !role) return;

            // Leave any previous room this socket was occupying
            if (joinedCode && (joinedCode !== code || joinedRole !== role)) {
                cleanupClientFromRoom(ws, joinedCode, joinedRole);
            }

            if (!rooms.has(code)) {
                rooms.set(code, { host: null, controller: null });
            }
            const room = rooms.get(code);

            // Terminate stale socket if an older socket is still lingering for this role
            if (room[role] && room[role] !== ws && room[role].readyState === WebSocket.OPEN) {
                console.log(`[Signaling] Closing stale ${role} socket in room: ${code}`);
                room[role].terminate();
            }
			
			// Prevent an accidental duplicate host from overwriting an already-connected live host
    if (role === 'host' && room.host && room.host !== ws && room.host.readyState === WebSocket.OPEN) {
        console.log(`[Signaling] Replacing existing host socket in room: ${code}`);
        room.host.terminate();
    }

            room[role] = ws;
            joinedCode = code;
            joinedRole = role;

            console.log(`[Signaling] ${role} joined room: ${code}`);

            const peer = room[otherRole(role)];
            if (peer && peer.readyState === WebSocket.OPEN) {
                console.log(`[Signaling] Triggering WebRTC negotiation for room: ${code}`);
                send(room.host, { type: 'peer-joined' });
                send(room.controller, { type: 'peer-joined' });
            }
            return;
        }

        // Controller connection request
        if (msg.type === 'connect') {
            const code = msg.code;
            const room = rooms.get(code);
            if (!room || !room.host || room.host.readyState !== WebSocket.OPEN) {
                send(ws, { type: 'error', message: 'Host not found' });
                return;
            }
            room.controller = ws;
            joinedCode = code;
            joinedRole = 'controller';
            send(room.host, { type: 'peer-joined' });
            send(ws, { type: 'peer-joined' });
            return;
        }

        // Relay SDP / ICE Candidates
        if (!joinedCode || !joinedRole) return;
        const room = rooms.get(joinedCode);
        if (!room) return;
        const peer = room[otherRole(joinedRole)];
        if (peer && peer.readyState === WebSocket.OPEN) {
            send(peer, msg);
        }
    });

    ws.on('close', () => {
        cleanupClientFromRoom(ws, joinedCode, joinedRole);
        joinedCode = null;
        joinedRole = null;
    });

    ws.on('error', () => {
        cleanupClientFromRoom(ws, joinedCode, joinedRole);
        joinedCode = null;
        joinedRole = null;
    });
});

// Ping all clients every 15 seconds to detect and clean up dead/crashed connections
const heartbeatInterval = setInterval(() => {
    wss.clients.forEach((ws) => {
        if (ws.isAlive === false) {
            return ws.terminate();
        }
        ws.isAlive = false;
        ws.ping();
    });
}, 15000);

wss.on('close', () => {
    clearInterval(heartbeatInterval);
});

console.log(`Signaling server listening on port ${PORT}`);