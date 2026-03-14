package main

import (
	"bufio"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"
)

// Client 表示一个连接的客户端
type Client struct {
	conn     net.Conn
	nickname string
	ch       chan string
}

// Server 聊天服务器
type Server struct {
	listener net.Listener
	clients  map[*Client]bool
	mutex    sync.RWMutex
	history  []string
}

// NewServer 创建新的聊天服务器
func NewServer(port string) (*Server, error) {
	listener, err := net.Listen("tcp", ":"+port)
	if err != nil {
		return nil, err
	}

	return &Server{
		listener: listener,
		clients:  make(map[*Client]bool),
		history:  make([]string, 0),
	}, nil
}

// Start 启动服务器
func (s *Server) Start() {
	fmt.Printf("🚀 TCP 聊天服务器启动在端口 %s\n", s.listener.Addr().(*net.TCPAddr).Port)
	fmt.Println("等待客户端连接...")

	for {
		conn, err := s.listener.Accept()
		if err != nil {
			fmt.Printf("接受连接错误: %v\n", err)
			continue
		}

		go s.handleClient(conn)
	}
}

// handleClient 处理客户端连接
func (s *Server) handleClient(conn net.Conn) {
	defer conn.Close()

	// 创建新客户端
	client := &Client{
		conn:     conn,
		nickname: conn.RemoteAddr().String(),
		ch:       make(chan string, 100),
	}

	// 发送欢迎消息
	client.ch <- "🎉 欢迎来到 Go TCP 聊天室！"
	client.ch <- "💡 使用 /nick <昵称> 设置你的昵称"
	client.ch <- "💡 使用 /list 查看在线用户"
	client.ch <- "💡 使用 /help 查看帮助"
	client.ch <- "💡 使用 /quit 退出聊天室"

	// 发送历史消息
	s.mutex.RLock()
	for _, msg := range s.history {
		client.ch <- msg
	}
	s.mutex.RUnlock()

	// 添加客户端到列表
	s.mutex.Lock()
	s.clients[client] = true
	s.mutex.Unlock()

	// 广播用户加入消息
	s.broadcast(fmt.Sprintf("👤 [%s] 加入了聊天室", client.nickname), client)

	// 启动发送消息的 goroutine
	go s.writeToClient(client)

	// 读取客户端消息
	scanner := bufio.NewScanner(conn)
	for scanner.Scan() {
		msg := scanner.Text()
		s.handleMessage(client, msg)
	}

	// 客户端断开连接
	s.removeClient(client)
}

// handleMessage 处理客户端发送的消息
func (s *Server) handleMessage(client *Client, msg string) {
	msg = strings.TrimSpace(msg)
	if msg == "" {
		return
	}

	// 处理命令
	if strings.HasPrefix(msg, "/") {
		s.handleCommand(client, msg)
		return
	}

	// 普通消息
	formattedMsg := fmt.Sprintf("[%s] %s", client.nickname, msg)
	s.addToHistory(formattedMsg)
	s.broadcast(formattedMsg, nil)
}

// handleCommand 处理命令
func (s *Server) handleCommand(client *Client, cmd string) {
	parts := strings.Fields(cmd)
	if len(parts) == 0 {
		return
	}

	switch parts[0] {
	case "/nick":
		if len(parts) < 2 {
			client.ch <- "❌ 用法: /nick <昵称>"
			return
		}
		oldNick := client.nickname
		client.nickname = parts[1]
		client.ch <- fmt.Sprintf("✅ 昵称已更改为: %s", client.nickname)
		s.broadcast(fmt.Sprintf("📝 [%s] 更名为 [%s]", oldNick, client.nickname), client)

	case "/list":
		s.mutex.RLock()
		client.ch <- fmt.Sprintf("📋 在线用户 (%d):", len(s.clients))
		for c := range s.clients {
			client.ch <- fmt.Sprintf("  • %s", c.nickname)
		}
		s.mutex.RUnlock()

	case "/help":
		client.ch <- "📖 可用命令:"
		client.ch <- "  /nick <昵称> - 更改昵称"
		client.ch <- "  /list        - 查看在线用户"
		client.ch <- "  /history     - 查看最近消息"
		client.ch <- "  /help        - 显示帮助"
		client.ch <- "  /quit        - 退出聊天室"

	case "/history":
		s.mutex.RLock()
		client.ch <- fmt.Sprintf("📜 最近 %d 条消息:", len(s.history))
		for _, msg := range s.history {
			client.ch <- msg
		}
		s.mutex.RUnlock()

	case "/quit":
		client.ch <- "👋 再见！"
		client.conn.Close()

	default:
		client.ch <- fmt.Sprintf("❌ 未知命令: %s", parts[0])
	}
}

// broadcast 广播消息给所有客户端
func (s *Server) broadcast(msg string, exclude *Client) {
	s.mutex.RLock()
	defer s.mutex.RUnlock()

	timestamp := time.Now().Format("15:04:05")
	formattedMsg := fmt.Sprintf("[%s] %s", timestamp, msg)

	for client := range s.clients {
		if client != exclude {
			select {
			case client.ch <- formattedMsg:
			default:
				// 通道满，丢弃消息
			}
		}
	}
}

// addToHistory 添加消息到历史记录
func (s *Server) addToHistory(msg string) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.history = append(s.history, msg)
	// 只保留最近 100 条
	if len(s.history) > 100 {
		s.history = s.history[len(s.history)-100:]
	}
}

// removeClient 移除客户端
func (s *Server) removeClient(client *Client) {
	s.mutex.Lock()
	delete(s.clients, client)
	s.mutex.Unlock()

	close(client.ch)
	s.broadcast(fmt.Sprintf("👤 [%s] 离开了聊天室", client.nickname), nil)
}

// writeToClient 向客户端发送消息
func (s *Server) writeToClient(client *Client) {
	for msg := range client.ch {
		_, err := fmt.Fprintln(client.conn, msg)
		if err != nil {
			return
		}
	}
}

func main() {
	server, err := NewServer("8888")
	if err != nil {
		fmt.Printf("启动服务器失败: %v\n", err)
		return
	}

	server.Start()
}
