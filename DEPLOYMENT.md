# 🚀 Production Deployment Guide

## Prerequisites
- Render account (render.com)
- Neon database (neon.tech)
- Discord Bot Token

## 1. Database Setup (Neon)
1. Create a new Neon project
2. Copy your connection string from the dashboard
3. Format: `postgresql://username:password@host.neon.tech/neondb?sslmode=require`

## 2. Render Deployment
1. Connect your GitHub repository to Render
2. Create a new Web Service
3. Use these settings:
   - **Build Command**: `npm install`
   - **Start Command**: `node index.js`
   - **Environment**: Node
   - **Plan**: Starter (or higher)

## 3. Environment Variables
Set these in Render dashboard:
```
DISCORD_TOKEN=your_discord_bot_token
DATABASE_URL=your_neon_connection_string
NODE_ENV=production
PORT=3000
```

## 4. Health Check
- Render will automatically use `/health` endpoint
- Monitor at: `https://your-app.onrender.com/health`

## 5. Post-Deployment Verification
1. Check health endpoint returns "healthy" status
2. Verify Discord bot is online in your server
3. Test LFG commands work properly
4. Monitor logs for any issues

## 🔧 Production Features
- ✅ Automatic database table creation
- ✅ Session persistence across restarts
- ✅ Memory leak prevention
- ✅ Graceful shutdown handling
- ✅ Comprehensive error logging
- ✅ Real-time health monitoring

## 📊 Monitoring
Access detailed system metrics at `/health`:
- Discord connection status
- Database pool status
- Memory usage (MB)
- Active sessions count
- Bot uptime

## 🚨 Troubleshooting
- Check Render logs for error details
- Verify environment variables are set
- Ensure Discord bot has proper permissions
- Test database connection manually