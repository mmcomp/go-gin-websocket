package main

import (
	"log"
	"net/http"
	"sync"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/gorilla/websocket"
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

type Socket struct {
	conn *websocket.Conn
	mu   sync.Mutex
	id   string
}

func NewSocket(conn *websocket.Conn, id string) *Socket {
	return &Socket{
		conn: conn,
		id:   id,
	}
}

type ConnectedSockets struct {
	mu      sync.Mutex
	sockets map[string]*Socket
}

func NewConnectedSockets() *ConnectedSockets {
	return &ConnectedSockets{
		sockets: make(map[string]*Socket),
	}
}

func (cs *ConnectedSockets) Add(socket *Socket) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	cs.sockets[socket.id] = socket
}

func (cs *ConnectedSockets) Remove(id string) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	delete(cs.sockets, id)
}

func (cs *ConnectedSockets) Get(id string) *Socket {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	return cs.sockets[id]
}

func (cs *ConnectedSockets) Len() int {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	return len(cs.sockets)
}

func handleWebSocket(conn *websocket.Conn, connectedSockets *ConnectedSockets) {
	defer func() {
		err := conn.Close()
		if err != nil {
			log.Println("Failed to close WebSocket connection:", err)
		}
	}()

	id := uuid.New().String()
	socket := NewSocket(conn, id)
	connectedSockets.Add(socket)
	defer connectedSockets.Remove(id)
	log.Println(socket.id, "Connected to WebSocket")

	for {
		log.Println("Scoket count:", connectedSockets.Len())
		messageType, message, err := conn.ReadMessage()
		if err != nil {
			log.Println(socket.id, "Failed to read message:", err)
			connectedSockets.Remove(id)
			return
		}
		log.Printf("%s Received message: %s", socket.id, message)
		log.Printf("%s Message type: %d", socket.id, messageType)
		err = conn.WriteMessage(messageType, message)
		if err != nil {
			log.Println(socket.id, "Failed to write message:", err)
			connectedSockets.Remove(id)
			return
		}
	}
}

func main() {
	connectedSockets := NewConnectedSockets()
	router := gin.Default()
	router.GET("/", func(c *gin.Context) {
		c.JSON(200, gin.H{"message": "Hello, World!"})
	})
	router.GET("/ws", func(c *gin.Context) {
		log.Println("Upgrading to WebSocket")
		conn, err := upgrader.Upgrade(c.Writer, c.Request, nil)
		if err != nil {
			log.Println("Failed to upgrade to WebSocket:", err)
			return
		}

		go handleWebSocket(conn, connectedSockets)
	})
	router.Run(":8080")
}
