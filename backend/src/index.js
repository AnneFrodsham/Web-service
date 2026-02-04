const express = require('express');
const { createServer } = require('http');
const { Server } = require('socket.io');
const cors = require('cors');
const path = require('path');

const app = express();
const httpServer = createServer(app);

// CORS配置 - 允许所有来源
const io = new Server(httpServer, {
  cors: {
    origin: "*",
    methods: ["GET", "POST"],
    credentials: true
  },
  transports: ['websocket', 'polling']
});

// 中间件
app.use(cors({
  origin: "*",
  credentials: true
}));
app.use(express.json({ limit: '10mb' }));
app.use(express.static(path.join(__dirname, '../public')));

// 存储房间数据
const rooms = new Map();

// 清理过期房间（24小时）
setInterval(() => {
  const now = Date.now();
  for (const [roomId, room] of rooms.entries()) {
    if (now - room.createdAt > 24 * 60 * 60 * 1000) {
      rooms.delete(roomId);
      console.log(`清理过期房间: ${roomId}`);
    }
  }
}, 60 * 60 * 1000); // 每小时清理一次

// Socket.IO 连接处理
io.on('connection', (socket) => {
  console.log('新客户端连接:', socket.id);

  // 加入房间
  socket.on('join-room', (data) => {
    const { roomId, role, name } = data;
    
    socket.join(roomId);
    socket.roomId = roomId;
    socket.role = role;
    socket.userName = name;
    
    // 初始化房间
    if (!rooms.has(roomId)) {
      rooms.set(roomId, {
        id: roomId,
        teacher: null,
        students: new Map(),
        currentTask: null,
        submissions: new Map(),
        createdAt: Date.now()
      });
    }
    
    const room = rooms.get(roomId);
    
    if (role === 'teacher') {
      room.teacher = { id: socket.id, name };
      console.log(`教师 ${name} 加入房间 ${roomId}`);
      
      // 通知教师当前房间状态
      socket.emit('room-state', {
        students: Array.from(room.students.values()),
        currentTask: room.currentTask,
        submissions: Array.from(room.submissions.entries()).map(([id, sub]) => ({
          studentId: id,
          ...sub
        }))
      });
    } else {
      const studentInfo = { 
        id: socket.id, 
        name, 
        joinedAt: Date.now(),
        status: 'online'
      };
      room.students.set(socket.id, studentInfo);
      console.log(`学生 ${name} 加入房间 ${roomId}`);
      
      // 通知教师有新学生加入
      if (room.teacher) {
        io.to(room.teacher.id).emit('student-joined', studentInfo);
      }
      
      // 发送当前任务给学生
      if (room.currentTask) {
        socket.emit('new-task', room.currentTask);
      }
    }
    
    // 通知房间内所有人成员变化
    io.to(roomId).emit('members-update', {
      teacher: room.teacher,
      students: Array.from(room.students.values())
    });
  });

  // 教师发布任务
  socket.on('publish-task', (task) => {
    const roomId = socket.roomId;
    if (!roomId || !rooms.has(roomId)) return;
    
    const room = rooms.get(roomId);
    if (socket.role !== 'teacher') {
      socket.emit('error', { message: '只有教师可以发布任务' });
      return;
    }
    
    room.currentTask = {
      ...task,
      publishedAt: Date.now()
    };
    
    console.log(`房间 ${roomId} 发布新任务:`, task.title);
    
    // 广播任务给所有学生
    socket.to(roomId).emit('new-task', room.currentTask);
    
    // 确认发布成功
    socket.emit('task-published', { success: true, taskId: task.id });
  });

  // 学生提交作业
  socket.on('submit-work', (submission) => {
    const roomId = socket.roomId;
    if (!roomId || !rooms.has(roomId)) return;
    
    const room = rooms.get(roomId);
    if (socket.role !== 'student') {
      socket.emit('error', { message: '只有学生可以提交作业' });
      return;
    }
    
    const submissionData = {
      ...submission,
      studentId: socket.id,
      studentName: socket.userName,
      submittedAt: Date.now()
    };
    
    room.submissions.set(socket.id, submissionData);
    
    console.log(`学生 ${socket.userName} 在房间 ${roomId} 提交作业`);
    
    // 通知教师有新提交
    if (room.teacher) {
      io.to(room.teacher.id).emit('new-submission', submissionData);
    }
    
    // 确认提交成功
    socket.emit('submission-received', { success: true });
  });

  // 教师更新任务
  socket.on('update-task', (task) => {
    const roomId = socket.roomId;
    if (!roomId || !rooms.has(roomId)) return;
    
    const room = rooms.get(roomId);
    if (socket.role !== 'teacher') {
      socket.emit('error', { message: '只有教师可以更新任务' });
      return;
    }
    
    room.currentTask = {
      ...task,
      updatedAt: Date.now()
    };
    
    console.log(`房间 ${roomId} 更新任务:`, task.title);
    
    // 广播更新给所有学生
    socket.to(roomId).emit('task-updated', room.currentTask);
    
    socket.emit('task-updated-confirm', { success: true });
  });

  // 获取房间状态
  socket.on('get-room-state', () => {
    const roomId = socket.roomId;
    if (!roomId || !rooms.has(roomId)) {
      socket.emit('room-state', null);
      return;
    }
    
    const room = rooms.get(roomId);
    socket.emit('room-state', {
      id: room.id,
      teacher: room.teacher,
      students: Array.from(room.students.values()),
      currentTask: room.currentTask,
      submissionCount: room.submissions.size
    });
  });

  // 教师请求所有提交
  socket.on('get-submissions', () => {
    const roomId = socket.roomId;
    if (!roomId || !rooms.has(roomId)) return;
    
    const room = rooms.get(roomId);
    if (socket.role !== 'teacher') {
      socket.emit('error', { message: '只有教师可以查看所有提交' });
      return;
    }
    
    const submissions = Array.from(room.submissions.entries()).map(([id, sub]) => ({
      studentId: id,
      ...sub
    }));
    
    socket.emit('all-submissions', submissions);
  });

  // 学生更新作业
  socket.on('update-submission', (submission) => {
    const roomId = socket.roomId;
    if (!roomId || !rooms.has(roomId)) return;
    
    const room = rooms.get(roomId);
    if (socket.role !== 'student') {
      socket.emit('error', { message: '只有学生可以更新作业' });
      return;
    }
    
    const existingSubmission = room.submissions.get(socket.id);
    if (!existingSubmission) {
      socket.emit('error', { message: '没有找到现有提交' });
      return;
    }
    
    const updatedSubmission = {
      ...existingSubmission,
      ...submission,
      updatedAt: Date.now()
    };
    
    room.submissions.set(socket.id, updatedSubmission);
    
    console.log(`学生 ${socket.userName} 在房间 ${roomId} 更新作业`);
    
    // 通知教师作业已更新
    if (room.teacher) {
      io.to(room.teacher.id).emit('submission-updated', updatedSubmission);
    }
    
    socket.emit('submission-updated-confirm', { success: true });
  });

  // 断开连接
  socket.on('disconnect', (reason) => {
    console.log('客户端断开连接:', socket.id, '原因:', reason);
    
    const roomId = socket.roomId;
    if (!roomId || !rooms.has(roomId)) return;
    
    const room = rooms.get(roomId);
    
    if (socket.role === 'teacher') {
      room.teacher = null;
      console.log(`教师离开房间 ${roomId}`);
      
      // 通知所有学生教师已离开
      io.to(roomId).emit('teacher-left');
    } else if (socket.role === 'student') {
      const student = room.students.get(socket.id);
      if (student) {
        student.status = 'offline';
        student.leftAt = Date.now();
        console.log(`学生 ${student.name} 离开房间 ${roomId}`);
        
        // 通知教师学生已离开
        if (room.teacher) {
          io.to(room.teacher.id).emit('student-left', { id: socket.id });
        }
      }
    }
    
    // 通知房间内所有人成员变化
    io.to(roomId).emit('members-update', {
      teacher: room.teacher,
      students: Array.from(room.students.values())
    });
  });
});

// REST API 路由

// 健康检查
app.get('/health', (req, res) => {
  res.json({ 
    status: 'ok', 
    timestamp: new Date().toISOString(),
    rooms: rooms.size,
    connections: io.engine.clientsCount
  });
});

// 获取所有房间（仅调试使用）
app.get('/api/rooms', (req, res) => {
  const roomList = Array.from(rooms.entries()).map(([id, room]) => ({
    id,
    teacher: room.teacher ? room.teacher.name : null,
    studentCount: room.students.size,
    submissionCount: room.submissions.size,
    hasTask: !!room.currentTask,
    createdAt: room.createdAt
  }));
  res.json(roomList);
});

// 获取特定房间信息
app.get('/api/rooms/:roomId', (req, res) => {
  const { roomId } = req.params;
  const room = rooms.get(roomId);
  
  if (!room) {
    return res.status(404).json({ error: '房间不存在' });
  }
  
  res.json({
    id: room.id,
    teacher: room.teacher,
    students: Array.from(room.students.values()),
    hasTask: !!room.currentTask,
    submissionCount: room.submissions.size
  });
});

// 获取房间统计
app.get('/api/stats', (req, res) => {
  let totalStudents = 0;
  let totalSubmissions = 0;
  
  for (const room of rooms.values()) {
    totalStudents += room.students.size;
    totalSubmissions += room.submissions.size;
  }
  
  res.json({
    rooms: rooms.size,
    activeConnections: io.engine.clientsCount,
    totalStudents,
    totalSubmissions
  });
});

// 前端路由 - 返回 index.html
app.get('*', (req, res) => {
  res.sendFile(path.join(__dirname, '../public/index.html'));
});

// 启动服务器
const PORT = process.env.PORT || 3000;
httpServer.listen(PORT, () => {
  console.log(`🚀 服务器启动成功！`);
  console.log(`📡 端口: ${PORT}`);
  console.log(`🌐 环境: ${process.env.NODE_ENV || 'development'}`);
  console.log(`⏰ 时间: ${new Date().toLocaleString()}`);
});

module.exports = { app, httpServer, io };
