const { Client, GatewayIntentBits, SlashCommandBuilder, EmbedBuilder, ButtonBuilder, ActionRowBuilder, ButtonStyle, PermissionFlagsBits } = require('discord.js');
const { Pool } = require('pg');
const { drizzle } = require('drizzle-orm/node-postgres');
const { pgTable, text, timestamp, integer, boolean, json } = require('drizzle-orm/pg-core');
const { eq, and, ne } = require('drizzle-orm');
const cron = require('node-cron');
const http = require('http');
const WebSocket = require('ws');
const fs = require('fs');
const path = require('path');

// Database configuration optimized for Render hosting stability
const pool = new Pool({
    connectionString: process.env.DATABASE_URL,
    max: 10, // Increased for better concurrency
    min: 2,  // Keep minimum connections alive
    idleTimeoutMillis: 30000, // Longer idle timeout
    connectionTimeoutMillis: 10000, // Longer connection timeout
    acquireTimeoutMillis: 5000,
    keepAlive: true, // Keep connections alive
    keepAliveInitialDelayMillis: 10000,
    ssl: process.env.DATABASE_URL?.includes('localhost') ? false : { rejectUnauthorized: false }
});

// Database connection monitoring
pool.on('connect', (client) => {
    console.log('🔗 New database client connected');
});

pool.on('error', (err, client) => {
    console.error('❌ Database pool error:', err);
    // Don't exit, let the pool handle reconnection
});

pool.on('remove', (client) => {
    console.log('🗑️ Database client removed from pool');
});

// Health check server for Render (client will be defined later)
let discordClient = null;

const server = http.createServer(async (req, res) => {
    if (req.url === '/health') {
        try {
            // Test database connection
            let dbStatus = 'unknown';
            let dbLatency = 0;
            try {
                const start = Date.now();
                await pool.query('SELECT 1');
                dbLatency = Date.now() - start;
                dbStatus = 'connected';
            } catch (error) {
                dbStatus = 'disconnected';
                console.error('Health check DB error:', error.message);
            }
            
            // Check Discord status
            const discordStatus = discordClient?.isReady() ? 'connected' : 'disconnected';
            const discordPing = discordClient?.ws?.ping || -1;
            
            // Memory usage
            const memUsage = process.memoryUsage();
            
            const healthData = {
                status: discordStatus === 'connected' && dbStatus === 'connected' ? 'healthy' : 'degraded',
                timestamp: new Date().toISOString(),
                uptime: Math.floor(process.uptime()),
                discord: {
                    status: discordStatus,
                    ping: discordPing,
                    guilds: discordClient?.guilds?.cache?.size || 0
                },
                database: {
                    status: dbStatus,
                    latency: dbLatency,
                    poolSize: pool.totalCount,
                    idleCount: pool.idleCount,
                    waitingCount: pool.waitingCount
                },
                memory: {
                    rss: Math.round(memUsage.rss / 1024 / 1024),
                    heapUsed: Math.round(memUsage.heapUsed / 1024 / 1024),
                    heapTotal: Math.round(memUsage.heapTotal / 1024 / 1024)
                },
                activeSessions: activeSessions?.size || 0,
                environment: process.env.NODE_ENV || 'production'
            };
            
            res.writeHead(200, { 
                'Content-Type': 'application/json',
                'Cache-Control': 'no-cache'
            });
            res.end(JSON.stringify(healthData, null, 2));
        } catch (error) {
            console.error('Health check error:', error);
            res.writeHead(500, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify({
                status: 'error',
                error: error.message,
                timestamp: new Date().toISOString()
            }));
        }
    } else if (req.url === '/ping') {
        res.writeHead(200, { 'Content-Type': 'text/plain' });
        res.end('pong');
    } else {
        res.writeHead(404);
        res.end('Not Found');
    }
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, '0.0.0.0', () => {
    console.log(`🌐 Health check server running on port ${PORT}`);
    console.log(`📊 Health endpoint: http://localhost:${PORT}/health`);
});

// Database schema definitions
const lfgSessions = pgTable('lfg_sessions', {
    id: text('id').primaryKey(),
    creatorId: text('creator_id').notNull(),
    guildId: text('guild_id').notNull(),
    channelId: text('channel_id').notNull(),
    messageId: text('message_id'),
    game: text('game').notNull(),
    gamemode: text('gamemode').notNull(),
    playersNeeded: integer('players_needed').notNull(),
    info: text('info'),
    status: text('status').notNull().default('waiting'),
    currentPlayers: json('current_players').notNull().default([]),
    confirmedPlayers: json('confirmed_players').notNull().default([]),
    voiceChannelId: text('voice_channel_id'),
    confirmationStartTime: timestamp('confirmation_start_time'),
    createdAt: timestamp('created_at').notNull().defaultNow(),
    updatedAt: timestamp('updated_at').notNull().defaultNow(),
    expiresAt: timestamp('expires_at').notNull(),
    isActive: boolean('is_active').notNull().default(true)
});

const guildSettings = pgTable('guild_settings', {
    guildId: text('guild_id').primaryKey(),
    lfgChannelId: text('lfg_channel_id'),
    createdAt: timestamp('created_at').notNull().defaultNow(),
    updatedAt: timestamp('updated_at').notNull().defaultNow()
});

const userSessions = pgTable('user_sessions', {
    userId: text('user_id').primaryKey(),
    sessionId: text('session_id').notNull(),
    createdAt: timestamp('created_at').notNull().defaultNow(),
    updatedAt: timestamp('updated_at').notNull().defaultNow()
});

const db = drizzle(pool, {
    schema: { lfgSessions, guildSettings, userSessions }
});

// Auto-create tables on startup for deployment environments
async function ensureDatabaseTables(retryCount = 0) {
    try {
        console.log('🔧 Checking database connection and tables...');
        
        // Test database connection first with retry logic
        const testQuery = await pool.query('SELECT 1 as test');
        console.log('✅ Database connection verified:', testQuery.rows[0]);
        
        // Create tables if they don't exist (safe for deployment)
        await pool.query(`
            CREATE TABLE IF NOT EXISTS lfg_sessions (
                id TEXT PRIMARY KEY,
                creator_id TEXT NOT NULL,
                guild_id TEXT NOT NULL,
                channel_id TEXT NOT NULL,
                message_id TEXT,
                game TEXT NOT NULL,
                gamemode TEXT NOT NULL,
                players_needed INTEGER NOT NULL,
                info TEXT,
                status TEXT NOT NULL DEFAULT 'waiting',
                current_players JSON NOT NULL DEFAULT '[]',
                confirmed_players JSON NOT NULL DEFAULT '[]',
                voice_channel_id TEXT,
                confirmation_start_time TIMESTAMP,
                created_at TIMESTAMP NOT NULL DEFAULT NOW(),
                updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
                expires_at TIMESTAMP NOT NULL,
                is_active BOOLEAN NOT NULL DEFAULT true
            );
        `);
        
        await pool.query(`
            CREATE TABLE IF NOT EXISTS guild_settings (
                guild_id TEXT PRIMARY KEY,
                lfg_channel_id TEXT,
                created_at TIMESTAMP NOT NULL DEFAULT NOW(),
                updated_at TIMESTAMP NOT NULL DEFAULT NOW()
            );
        `);
        
        await pool.query(`
            CREATE TABLE IF NOT EXISTS user_sessions (
                user_id TEXT PRIMARY KEY,
                session_id TEXT NOT NULL,
                created_at TIMESTAMP NOT NULL DEFAULT NOW(),
                updated_at TIMESTAMP NOT NULL DEFAULT NOW()
            );
        `);
        
        console.log('✅ Database tables verified/created successfully');
    } catch (error) {
        console.error('❌ Database setup failed:', error);
        console.error('🔍 Check your DATABASE_URL environment variable');
        
        // Retry logic for Render hosting (connection issues are common during startup)
        if (retryCount < 5 && (error.code === 'ECONNREFUSED' || error.code === 'ENOTFOUND' || error.message.includes('terminating'))) {
            console.log(`🔄 Retrying database setup (attempt ${retryCount + 1}/5) in 3 seconds...`);
            await new Promise(resolve => setTimeout(resolve, 3000));
            return ensureDatabaseTables(retryCount + 1);
        }
        
        throw error;
    }
}

// Database storage class
class DatabaseStorage {
    async createSession(session) {
        try {
            const [createdSession] = await db
                .insert(lfgSessions)
                .values({
                    ...session,
                    expiresAt: new Date(Date.now() + 20 * 60 * 1000),
                    updatedAt: new Date()
                })
                .returning();
            return createdSession;
        } catch (error) {
            console.error('❌ Database error creating session:', error);
            throw error;
        }
    }

    async getSession(sessionId) {
        try {
            const [session] = await db
                .select()
                .from(lfgSessions)
                .where(and(eq(lfgSessions.id, sessionId), eq(lfgSessions.isActive, true)));
            return session || undefined;
        } catch (error) {
            console.error('❌ Database error getting session:', error);
            throw error;
        }
    }

    async updateSession(sessionId, updates) {
        try {
            const [updatedSession] = await db
                .update(lfgSessions)
                .set({ ...updates, updatedAt: new Date() })
                .where(eq(lfgSessions.id, sessionId))
                .returning();
            return updatedSession;
        } catch (error) {
            console.error('❌ Database error updating session:', error);
            throw error;
        }
    }

    async deleteSession(sessionId) {
        try {
            await db
                .update(lfgSessions)
                .set({ isActive: false, updatedAt: new Date() })
                .where(eq(lfgSessions.id, sessionId));
        } catch (error) {
            console.error('❌ Database error deleting session:', error);
            throw error;
        }
    }

    async getActiveSessions() {
        try {
            const sessions = await db
                .select()
                .from(lfgSessions)
                .where(eq(lfgSessions.isActive, true));
            return sessions;
        } catch (error) {
            console.error('❌ Database error getting active sessions:', error);
            return [];
        }
    }

    async setUserSession(userId, sessionId) {
        try {
            await db
                .insert(userSessions)
                .values({ userId, sessionId, updatedAt: new Date() })
                .onConflictDoUpdate({
                    target: userSessions.userId,
                    set: { sessionId, updatedAt: new Date() }
                });
        } catch (error) {
            console.error('❌ Database error setting user session:', error);
            throw error;
        }
    }

    async getUserSession(userId) {
        try {
            const [userSession] = await db
                .select()
                .from(userSessions)
                .where(eq(userSessions.userId, userId));
            return userSession?.sessionId;
        } catch (error) {
            console.error('❌ Database error getting user session:', error);
            return null;
        }
    }

    async removeUserSession(userId) {
        try {
            await db
                .delete(userSessions)
                .where(eq(userSessions.userId, userId));
        } catch (error) {
            console.error('❌ Database error removing user session:', error);
            throw error;
        }
    }

    async createGuildSettings(settings) {
        try {
            const [createdSettings] = await db
                .insert(guildSettings)
                .values({ ...settings, updatedAt: new Date() })
                .onConflictDoUpdate({
                    target: guildSettings.guildId,
                    set: { ...settings, updatedAt: new Date() }
                })
                .returning();
            return createdSettings;
        } catch (error) {
            console.error('❌ Database error creating guild settings:', error);
            throw error;
        }
    }

    async getGuildSettings(guildId) {
        try {
            const [settings] = await db
                .select()
                .from(guildSettings)
                .where(eq(guildSettings.guildId, guildId));
            return settings || undefined;
        } catch (error) {
            console.error('❌ Database error getting guild settings:', error);
            return undefined;
        }
    }

    async updateGuildSettings(guildId, updates) {
        try {
            const [updatedSettings] = await db
                .update(guildSettings)
                .set({ ...updates, updatedAt: new Date() })
                .where(eq(guildSettings.guildId, guildId))
                .returning();
            return updatedSettings || undefined;
        } catch (error) {
            console.error('❌ Database error updating guild settings:', error);
            return undefined;
        }
    }
}

const storage = new DatabaseStorage();

// Discord client setup with optimized intents
const client = new Client({
    intents: [
        GatewayIntentBits.Guilds,
        GatewayIntentBits.GuildVoiceStates,
    ],
    sweepers: {
        messages: {
            interval: 60,
            lifetime: 1800,
        },
        users: {
            interval: 60,
            filter: () => user => user.bot && client.user && user.id !== client.user.id,
        }
    }
});

// Set reference for health check
discordClient = client;

// In-memory session storage (backed by database for persistence)
const activeSessions = new Map();
const userCreatedSessions = new Map();
const emptyChannelTimestamps = new Map();
const sessionTimeouts = new Map();
const sessionUpdateIntervals = new Map();
const voiceChannelUsage = new Map(); // Track if voice channels have ever been used
const guildSettingsCache = new Map();

// Game configurations
const games = [
    { name: 'Valorant', value: 'valorant' },
    { name: 'Fortnite', value: 'fortnite' },
    { name: 'Brawlhalla', value: 'brawlhalla' },
    { name: 'The Finals', value: 'thefinals' },
    { name: 'Roblox', value: 'roblox' },
    { name: 'Minecraft', value: 'minecraft' },
    { name: 'Marvel Rivals', value: 'marvelrivals' },
    { name: 'Rocket League', value: 'rocketleague' },
    { name: 'Apex Legends', value: 'apexlegends' },
    { name: 'Call of Duty', value: 'callofduty' },
    { name: 'Overwatch', value: 'overwatch' }
];

// Game image mappings
const gameImages = {
    'valorant': 'game_images/Valorant_game_logo_image_719cd97d.png',
    'fortnite': 'game_images/Fortnite_game_logo_image_be1d44e2.png',
    'brawlhalla': 'game_images/Brawlhalla_game_logo_image_9d957b04.png',
    'thefinals': 'game_images/The_Finals_game_image_2f174542.png',
    'roblox': 'game_images/Roblox_game_logo_image_d08e4c7f.png',
    'minecraft': 'game_images/Minecraft_game_logo_image_ba606336.png',
    'marvelrivals': 'game_images/Marvel_Rivals_game_image_b48309bd.png',
    'rocketleague': 'game_images/Rocket_League_game_image_3aa3951f.png',
    'apexlegends': 'game_images/Apex_Legends_game_image_8f6aa361.png',
    'callofduty': 'game_images/Call_of_Duty_game_image_b3ac3ac0.png',
    'overwatch': 'game_images/Overwatch_game_logo_image_16c19b50.png'
};

const gameModes = {
    valorant: ['Competitive', 'Unrated', 'Spike Rush', 'Deathmatch'],
    fortnite: ['Battle Royale', 'Zero Build', 'Creative', 'Save the World'],
    brawlhalla: ['1v1', '2v2', 'Ranked', 'Experimental'],
    thefinals: ['Quick Cash', 'Bank It', 'Tournament'],
    roblox: ['Various', 'Roleplay', 'Simulator', 'Obby'],
    minecraft: ['Survival', 'Creative', 'PvP', 'Minigames'],
    marvelrivals: ['Quick Match', 'Competitive', 'Custom'],
    rocketleague: ['3v3', '2v2', '1v1', 'Hoops'],
    apexlegends: ['Trios', 'Duos', 'Ranked', 'Arenas'],
    callofduty: ['Multiplayer', 'Warzone', 'Search & Destroy'],
    overwatch: ['Competitive', 'Quick Play', 'Arcade']
};

// Enhanced permission checking for administrator accounts
// Check if LFG commands are allowed in the current channel
function isLFGChannelAllowed(guildId, channelId) {
    const guildSettings = guildSettingsCache.get(guildId);
    
    // If no channel is set, allow in any channel
    if (!guildSettings || !guildSettings.lfgChannelId) {
        return true;
    }
    
    // Only allow in the designated LFG channel
    return guildSettings.lfgChannelId === channelId;
}

function hasRequiredPermissions(guild, member) {
    try {
        // Check if user has administrator permission - this should override all other permissions
        if (member && member.permissions.has(PermissionFlagsBits.Administrator)) {
            console.log(`✅ User ${member.user.username} has Administrator permission`);
            return true;
        }

        // Get bot member and check specific permissions
        const botMember = guild.members.cache.get(client.user.id);
        if (!botMember) {
            console.error('❌ Bot member not found in guild cache');
            return false;
        }

        // Check if bot has administrator permission
        if (botMember.permissions.has(PermissionFlagsBits.Administrator)) {
            console.log(`✅ Bot has Administrator permission in ${guild.name}`);
            return true;
        }

        // Check individual required permissions
        const requiredPermissions = [
            PermissionFlagsBits.ManageChannels,
            PermissionFlagsBits.Connect
        ];

        const missingPermissions = requiredPermissions.filter(permission => 
            !botMember.permissions.has(permission)
        );

        if (missingPermissions.length > 0) {
            console.error(`❌ Bot missing permissions in ${guild.name}:`, missingPermissions);
            return false;
        }

        console.log(`✅ Bot has all required permissions in ${guild.name}`);
        return true;

    } catch (error) {
        console.error('❌ Error checking permissions:', error);
        return false;
    }
}

// Generate unique session ID
function generateSessionId() {
    return Math.random().toString(36).substring(2, 15) + Math.random().toString(36).substring(2, 15);
}

// Create safe category name
function createSafeCategoryName(gameName) {
    return `🎮 ${gameName}`.substring(0, 100);
}

// Create safe channel name
function createSafeChannelName(gameName, gamemode, sessionId) {
    const shortId = sessionId.slice(-6);
    return `${gameName}-${gamemode}-${shortId}`.toLowerCase().replace(/[^a-z0-9-]/g, '').substring(0, 100);
}

// Get or create game category with enhanced error handling
async function getOrCreateGameCategory(guild, gameName) {
    try {
        const categoryName = createSafeCategoryName(gameName);
        
        // Look for existing category (case-insensitive)
        let category = guild.channels.cache.find(channel => 
            channel.type === 4 && // CategoryChannel type
            channel.name.toLowerCase() === categoryName.toLowerCase()
        );

        if (!category) {
            console.log(`📁 Creating new category: ${categoryName}`);
            category = await guild.channels.create({
                name: categoryName,
                type: 4, // CategoryChannel
                reason: 'LFG Bot: Creating game category for voice channels'
            });
            console.log(`✅ Created category: ${category.name}`);
        }

        return category;
    } catch (error) {
        console.error(`❌ Failed to get/create category for ${gameName}:`, error);
        throw error;
    }
}

// Create private voice channel with enhanced error handling
async function createPrivateVoiceChannel(guild, gameName, gamemode, sessionId, members) {
    try {
        console.log(`🔊 Creating voice channel for ${gameName} - ${gamemode}`);
        
        const category = await getOrCreateGameCategory(guild, gameName);
        const channelName = createSafeChannelName(gameName, gamemode, sessionId);

        // Create permission overwrites for members
        const permissionOverwrites = [
            {
                id: guild.roles.everyone.id,
                deny: [PermissionFlagsBits.ViewChannel, PermissionFlagsBits.Connect]
            },
            {
                id: client.user.id,
                allow: [PermissionFlagsBits.ViewChannel, PermissionFlagsBits.Connect, PermissionFlagsBits.ManageChannels]
            }
        ];

        // Add permissions for each member
        members.forEach(member => {
            permissionOverwrites.push({
                id: member.id,
                allow: [PermissionFlagsBits.ViewChannel, PermissionFlagsBits.Connect]
            });
        });

        const voiceChannel = await guild.channels.create({
            name: channelName,
            type: 2, // VoiceChannel
            parent: category.id,
            permissionOverwrites: permissionOverwrites,
            reason: `LFG Bot: Creating private voice channel for ${gameName} session`
        });

        console.log(`✅ Created voice channel: ${voiceChannel.name}`);
        return voiceChannel;

    } catch (error) {
        console.error(`❌ Failed to create voice channel for ${gameName}:`, error);
        throw error;
    }
}

// Enhanced permission error message
function getPermissionErrorMessage() {
    return '❌ **Bot is missing required permissions!** Please ensure the bot has:\n\n' +
           '• **Manage Channels** permission\n' +
           '• **Connect** to voice channels permission\n\n' +
           'Contact a server admin to fix bot permissions.';
}

// Create LFG embed with minimal styling, game images, timer, progress bar, and crown for creator
function createLFGEmbed(session) {
    const gameDisplayName = games.find(g => g.value === session.game)?.name || session.game;
    const currentPlayers = session.currentPlayers.length;
    const totalPlayers = session.playersNeeded;
    const statusEmoji = currentPlayers >= totalPlayers ? '✅' : '🔍';
    
    // Create progress bar
    const progressPercentage = (currentPlayers / totalPlayers) * 100;
    const progressBars = 10; // Total progress bar segments
    const filledBars = Math.round((progressPercentage / 100) * progressBars);
    const progressBar = '🟩'.repeat(filledBars) + '⬜'.repeat(progressBars - filledBars);
    
    // Calculate remaining time or show ready status
    let timeDisplay;
    
    // Check if session is full and all players confirmed
    const isFullyConfirmed = currentPlayers >= totalPlayers && 
                           session.confirmedPlayers && 
                           session.confirmedPlayers.length === currentPlayers;
    
    if (isFullyConfirmed) {
        timeDisplay = '🎉 Ready to Play!';
    } else {
        const createdTime = new Date(session.createdAt).getTime();
        const currentTime = Date.now();
        const elapsedTime = currentTime - createdTime;
        const remainingTime = Math.max(0, (20 * 60 * 1000) - elapsedTime); // 20 minutes total
        const remainingMinutes = Math.floor(remainingTime / (1000 * 60));
        const remainingSeconds = Math.floor((remainingTime % (1000 * 60)) / 1000);
        timeDisplay = remainingTime > 0 ? `${remainingMinutes}m ${remainingSeconds}s` : 'Expired';
    }
    
    const embed = new EmbedBuilder()
        .setTitle(`${statusEmoji} ${gameDisplayName} - ${session.gamemode}`)
        .setColor(currentPlayers >= totalPlayers ? 0x00ff00 : 0x3498db)
        .addFields(
            { name: '👥 Players', value: `${progressBar}\n${currentPlayers}/${totalPlayers}`, inline: true },
            { name: '🎮 Game Mode', value: session.gamemode, inline: true },
            { name: '👑 Created by', value: `<@${session.creatorId}>`, inline: true },
            { name: isFullyConfirmed ? '🎉 Status' : '⏱️ Time Remaining', value: timeDisplay, inline: true }
        )
        .setFooter({ text: `Session ID: ${session.id.slice(-6)} | Created` })
        .setTimestamp(new Date(session.createdAt));

    // Add game image if available
    const imagePath = gameImages[session.game];
    if (imagePath && fs.existsSync(imagePath)) {
        embed.setImage(`attachment://${path.basename(imagePath)}`);
    }

    if (session.info) {
        embed.addFields({ name: '📝 Additional Info', value: session.info });
    }

    if (session.currentPlayers.length > 0) {
        const playerList = session.currentPlayers.map((player, index) => {
            let emoji = '•';
            if (index === 0) {
                emoji = '👑'; // Crown for session creator
            }
            if (session.confirmedPlayers && session.confirmedPlayers.some(cp => cp.id === player.id || cp === player.id)) {
                emoji += ' ✅'; // Add checkmark for confirmed players
            }
            return `${emoji} <@${player.id}>`;
        }).join('\n');
        embed.addFields({ name: '🎯 Current Players', value: playerList });
    }

    // Add voice channel info if available
    if (session.voiceChannelId) {
        embed.addFields({ 
            name: '🔊 Voice Channel', 
            value: `<#${session.voiceChannelId}>`, 
            inline: true 
        });
    }

    return embed;
}

// Create LFG embed with attachment for game image
function createLFGEmbedWithAttachment(session) {
    const embed = createLFGEmbed(session);
    const imagePath = gameImages[session.game];
    
    if (imagePath && fs.existsSync(imagePath)) {
        const attachment = {
            attachment: imagePath,
            name: path.basename(imagePath)
        };
        return { embed, attachment };
    }
    
    return { embed, attachment: null };
}

// Create action buttons for LFG sessions
function createLFGButtons(sessionId, session) {
    const isFull = session.currentPlayers.length >= session.playersNeeded;
    
    if (!isFull) {
        // Show join button when not full
        const joinButton = new ButtonBuilder()
            .setCustomId(`join_${sessionId}`)
            .setLabel('Join Session')
            .setStyle(ButtonStyle.Success)
            .setEmoji('🎮');

        return new ActionRowBuilder().addComponents(joinButton);
    } else if (session.status === 'full' || session.status === 'confirmation') {
        // Show confirmation buttons when full
        const readyButton = new ButtonBuilder()
            .setCustomId(`ready_${sessionId}`)
            .setLabel('Ready!')
            .setStyle(ButtonStyle.Success)
            .setEmoji('✅');
            
        const notReadyButton = new ButtonBuilder()
            .setCustomId(`notready_${sessionId}`)
            .setLabel('Not Ready')
            .setStyle(ButtonStyle.Danger)
            .setEmoji('❌');

        return new ActionRowBuilder().addComponents(readyButton, notReadyButton);
    }
    
    // Fallback - disabled join button
    const joinButton = new ButtonBuilder()
        .setCustomId(`join_${sessionId}`)
        .setLabel('Join Session')
        .setStyle(ButtonStyle.Success)
        .setEmoji('🎮')
        .setDisabled(true);

    return new ActionRowBuilder().addComponents(joinButton);
}

// Start voice channel creation process
async function startVoiceChannelCreation(session) {
    try {
        const guild = client.guilds.cache.get(session.guildId);
        if (!guild) {
            console.error('❌ Guild not found for voice channel creation');
            return;
        }

        // Check permissions before creating channel
        if (!hasRequiredPermissions(guild, null)) {
            console.error('❌ Missing permissions for voice channel creation');
            return;
        }

        // Get member objects for voice channel permissions
        const members = [];
        for (const player of session.currentPlayers) {
            try {
                const member = await guild.members.fetch(player.id);
                if (member) members.push(member);
            } catch (error) {
                console.error(`❌ Failed to fetch member ${player.id}:`, error);
            }
        }

        if (members.length === 0) {
            console.error('❌ No valid members found for voice channel');
            return;
        }

        // Create the voice channel
        const voiceChannel = await createPrivateVoiceChannel(
            guild, 
            session.game, 
            session.gamemode, 
            session.id, 
            members
        );

        // Update session with voice channel ID
        session.voiceChannelId = voiceChannel.id;
        await storage.updateSession(session.id, { voiceChannelId: voiceChannel.id });

        console.log(`✅ Voice channel created for session ${session.id.slice(-6)}: ${voiceChannel.name}`);

        // Update the session message with voice channel info
        await updateSessionMessage(session);

        // Don't start monitoring yet - wait until session is full and ready
        // Mark voice channel as created but not yet used
        voiceChannelUsage.set(voiceChannel.id, false);

    } catch (error) {
        console.error('❌ Failed to create voice channel:', error);
        
        // Update session status to indicate voice channel creation failed
        session.status = 'voice_creation_failed';
        await storage.updateSession(session.id, { status: 'voice_creation_failed' });
        await updateSessionMessage(session);
    }
}

// Send confirmation message to each player's DMs
async function sendConfirmationMessage(session) {
    try {
        const guild = client.guilds.cache.get(session.guildId);
        if (!guild) return;

        const gameDisplayName = games.find(g => g.value === session.game)?.name || session.game;
        const confirmedCount = session.confirmedPlayers ? session.confirmedPlayers.length : 0;
        const totalPlayers = session.currentPlayers.length;
        
        // Create the confirmation embed for DMs
        const confirmationEmbed = new EmbedBuilder()
            .setColor(0xffaa00) // Orange color for warning
            .setTitle('🔔 Confirmation Phase Started')
            .setDescription('All players must confirm they\'re ready to play within 2 minutes.')
            .addFields(
                { name: '🎮 Game', value: `${gameDisplayName} - ${session.gamemode}`, inline: false },
                { name: '👥 Players', value: `${confirmedCount}/${totalPlayers}`, inline: true }
            );
            
        if (session.voiceChannelId) {
            confirmationEmbed.addFields({
                name: '🔊 Voice Channel',
                value: `<#${session.voiceChannelId}>`,
                inline: true
            });
        }

        const messageContent = `🚨 **TEAM CONFIRMATION REQUIRED!**\n\n` +
                              `Your **${gameDisplayName}** session is full! Please confirm you're ready to play.\n` +
                              `🚨 **You have 2 minutes to confirm!**`;

        // Create Ready and Not Ready buttons for DMs
        const readyButton = new ButtonBuilder()
            .setCustomId(`ready_${session.id}`)
            .setLabel('Ready!')
            .setStyle(ButtonStyle.Success)
            .setEmoji('✅');
            
        const notReadyButton = new ButtonBuilder()
            .setCustomId(`notready_${session.id}`)
            .setLabel('Not Ready')
            .setStyle(ButtonStyle.Danger)
            .setEmoji('❌');

        const buttonRow = new ActionRowBuilder().addComponents(readyButton, notReadyButton);

        // Send DM to each player
        let successfulDMs = 0;
        for (const player of session.currentPlayers) {
            try {
                const user = await client.users.fetch(player.id);
                await user.send({
                    content: messageContent,
                    embeds: [confirmationEmbed],
                    components: [buttonRow]
                });
                successfulDMs++;
                console.log(`📬 Sent confirmation DM to ${player.username}`);
            } catch (error) {
                console.error(`❌ Failed to send DM to ${player.username}:`, error.message);
                // User might have DMs disabled - that's okay, we'll continue
            }
        }

        console.log(`📢 Sent confirmation DMs for session ${session.id.slice(-6)} (${successfulDMs}/${totalPlayers} successful)`);

    } catch (error) {
        console.error('❌ Failed to send confirmation messages:', error);
    }
}

// Send ready notification to each player's DMs
async function sendReadyNotificationDMs(session, gameDisplayName) {
    try {
        // Create the ready embed for DMs
        const readyEmbed = new EmbedBuilder()
            .setColor(0x00ff00) // Green color for success
            .setTitle('🎉 Session is Ready!')
            .setDescription('All players confirmed - time to play!')
            .addFields(
                { name: '🎮 Game', value: `${gameDisplayName} - ${session.gamemode}`, inline: false },
                { name: '👥 Players', value: `${session.currentPlayers.length}/${session.currentPlayers.length}`, inline: true }
            );
            
        if (session.voiceChannelId) {
            readyEmbed.addFields({
                name: '🔊 Voice Channel',
                value: `<#${session.voiceChannelId}>`,
                inline: true
            });
        }

        const readyContent = `🎉 **${gameDisplayName} session is ready!**\n\n` +
                           `👥 All players confirmed - time to play!\n` +
                           `🔊 Join the voice channel: <#${session.voiceChannelId}>`;

        // Send ready notification DM to each player
        let successfulDMs = 0;
        for (const player of session.currentPlayers) {
            try {
                const user = await client.users.fetch(player.id);
                await user.send({
                    content: readyContent,
                    embeds: [readyEmbed]
                });
                successfulDMs++;
                console.log(`📬 Sent ready notification DM to ${player.username}`);
            } catch (error) {
                console.error(`❌ Failed to send ready DM to ${player.username}:`, error.message);
                // User might have DMs disabled - that's okay, we'll continue
            }
        }

        console.log(`✅ Sent ready notification DMs for session ${session.id.slice(-6)} (${successfulDMs}/${session.currentPlayers.length} successful)`);

    } catch (error) {
        console.error('❌ Failed to send ready notification DMs:', error);
    }
}

// Update session message with current status
async function updateSessionMessage(session, interaction = null) {
    try {
        const guild = client.guilds.cache.get(session.guildId);
        if (!guild) return;

        const channel = guild.channels.cache.get(session.channelId);
        if (!channel) return;

        const { embed, attachment } = createLFGEmbedWithAttachment(session);
        const buttons = createLFGButtons(session.id, session);
        
        const messagePayload = {
            embeds: [embed],
            components: [buttons]
        };

        // Add attachment if available
        if (attachment) {
            messagePayload.files = [attachment];
        }

        if (session.messageId) {
            // Update existing message
            try {
                const message = await channel.messages.fetch(session.messageId);
                await message.edit(messagePayload);
            } catch (error) {
                console.error('❌ Failed to update existing message:', error);
                // If message doesn't exist, create a new one
                const newMessage = await channel.send(messagePayload);
                session.messageId = newMessage.id;
                await storage.updateSession(session.id, { messageId: newMessage.id });
            }
        } else {
            // Create new message
            const message = await channel.send(messagePayload);
            session.messageId = message.id;
            await storage.updateSession(session.id, { messageId: message.id });
        }

    } catch (error) {
        console.error('❌ Failed to update session message:', error);
    }
}

// Handle user joining session - optimized for instant response
async function handleJoinSession(interaction, sessionId) {
    try {
        const session = activeSessions.get(sessionId);
        const userId = interaction.user.id;
        
        // Fast validation checks first - no defer needed for errors
        if (!session) {
            return interaction.reply({
                content: '❌ **Session not found!**\n\nThis LFG session may have expired or been deleted.',
                flags: 64
            });
        }

        // Check if user is already in this session
        if (session.currentPlayers.some(player => player.id === userId)) {
            const gameDisplayName = games.find(g => g.value === session.game)?.name || session.game;
            
            // Special message for session creators
            if (session.creatorId === userId) {
                return interaction.reply({
                    content: `✅ **You're already in this ${gameDisplayName} session!**\n\n🎮 You're all set to play! Use **/endlfg** to end your session if you want to create or join another.`,
                    flags: 64
                });
            } else {
                // Create private leave button for this user
                const leaveButton = new ButtonBuilder()
                    .setCustomId(`leave_${sessionId}`)
                    .setLabel('Leave Session')
                    .setStyle(ButtonStyle.Danger)
                    .setEmoji('🚪');
                
                const leaveButtonRow = new ActionRowBuilder().addComponents(leaveButton);
                
                return interaction.reply({
                    content: `✅ **You're already in this ${gameDisplayName} session!**\n\n🎮 You're all set to play! Use the **Leave Session** button if you want to leave.`,
                    components: [leaveButtonRow],
                    flags: 64
                });
            }
        }

        // Check if session is full
        if (session.currentPlayers.length >= session.playersNeeded) {
            return interaction.reply({
                content: '❌ **Session is full!**\n\n🔍 Look for other sessions or create your own with `/lfg`.',
                flags: 64
            });
        }
        
        // Only defer for database operations
        await interaction.deferReply({ flags: 64 });

        // Check if user is already in another session
        const existingUserSession = userCreatedSessions.get(userId);
        if (existingUserSession && existingUserSession !== sessionId) {
            return interaction.editReply({
                content: '❌ **You\'re already in another LFG session!**\n\n' +
                        '🎮 You can only be in one session at a time\n' +
                        '💡 Leave your current session first to join this one',
            });
        }

        // Check if user is a participant in any other session
        const participantSession = Array.from(activeSessions.values()).find(s => 
            s.id !== sessionId && s.currentPlayers.some(player => player.id === userId)
        );

        if (participantSession) {
            return interaction.editReply({
                content: '❌ **You\'re already in another LFG session!**\n\n' +
                        `🎮 Currently in: **${participantSession.game}** - ${participantSession.gamemode}\n` +
                        '💡 Leave that session first to join this one',
            });
        }

        // Add user to session
        session.currentPlayers.push({
            id: userId,
            username: interaction.user.username,
            joinedAt: new Date().toISOString()
        });

        // Update database
        await storage.updateSession(sessionId, {
            currentPlayers: session.currentPlayers,
            updatedAt: new Date()
        });

        // Track user session
        await storage.setUserSession(userId, sessionId);

        // Restart the 20-minute session timer since someone joined
        restartSessionTimer(sessionId);

        const gameDisplayName = games.find(g => g.value === session.game)?.name || session.game;

        // Create private leave button for this user
        const leaveButton = new ButtonBuilder()
            .setCustomId(`leave_${sessionId}`)
            .setLabel('Leave Session')
            .setStyle(ButtonStyle.Danger)
            .setEmoji('🚪');
        
        const leaveButtonRow = new ActionRowBuilder().addComponents(leaveButton);

        await interaction.editReply({
            content: `✅ **Successfully joined ${gameDisplayName}!**\n\n` +
                    `🎮 **Game:** ${gameDisplayName} - ${session.gamemode}\n` +
                    `👥 **Players:** ${session.currentPlayers.length}/${session.playersNeeded}\n` +
                    `👤 **Session Creator:** <@${session.creatorId}>\n\n` +
                    `📬 **You'll receive a DM when the session is full for confirmation!**`,
            components: [leaveButtonRow]
        });

        // If session has a voice channel, add the new player to it
        if (session.voiceChannelId) {
            try {
                const guild = client.guilds.cache.get(session.guildId);
                if (guild) {
                    const voiceChannel = guild.channels.cache.get(session.voiceChannelId);
                    const member = await guild.members.fetch(userId);
                    
                    if (voiceChannel && member) {
                        // Add permission for new player to access voice channel
                        await voiceChannel.permissionOverwrites.create(member, {
                            ViewChannel: true,
                            Connect: true
                        }, 'Player joined LFG session');
                        console.log(`🔊 Added voice channel access for ${interaction.user.username}`);
                    }
                }
            } catch (error) {
                console.error(`❌ Failed to add voice channel access for ${interaction.user.username}:`, error);
            }
        }

        // Check if session is now full for completion
        if (session.currentPlayers.length >= session.playersNeeded) {
            console.log(`🎯 Session ${sessionId.slice(-6)} is now full! Starting confirmation phase...`);
            session.status = 'confirmation';
            session.confirmedPlayers = [];
            await storage.updateSession(sessionId, { 
                status: 'confirmation',
                confirmedPlayers: []
            });
            
            // Send confirmation message to channel
            await sendConfirmationMessage(session);
            
            // Start confirmation timer (2 minutes)
            setTimeout(async () => {
                const currentSession = activeSessions.get(sessionId);
                if (currentSession && currentSession.status === 'confirmation') {
                    console.log(`⏰ Confirmation timeout for session ${sessionId.slice(-6)} - keeping confirmed players and continuing search`);
                    
                    // Keep only confirmed players
                    const confirmedPlayersList = currentSession.confirmedPlayers || [];
                    const confirmedPlayersData = currentSession.currentPlayers.filter(player => 
                        confirmedPlayersList.includes(player.id)
                    );
                    
                    // Remove unconfirmed players from user session tracking
                    const unconfirmedPlayers = currentSession.currentPlayers.filter(player => 
                        !confirmedPlayersList.includes(player.id)
                    );
                    for (const player of unconfirmedPlayers) {
                        await storage.removeUserSession(player.id);
                    }
                    
                    // Update session with only confirmed players and set back to waiting
                    currentSession.currentPlayers = confirmedPlayersData;
                    currentSession.status = 'waiting';
                    currentSession.confirmedPlayers = [];
                    
                    // Update voice channel permissions to remove unconfirmed players
                    if (currentSession.voiceChannelId && unconfirmedPlayers.length > 0) {
                        try {
                            const guild = client.guilds.cache.get(currentSession.guildId);
                            if (guild) {
                                const voiceChannel = guild.channels.cache.get(currentSession.voiceChannelId);
                                if (voiceChannel) {
                                    // Remove permissions for unconfirmed players
                                    for (const player of unconfirmedPlayers) {
                                        try {
                                            const member = await guild.members.fetch(player.id);
                                            if (member) {
                                                await voiceChannel.permissionOverwrites.delete(member, 'Player did not confirm readiness');
                                                console.log(`🔒 Removed voice channel access for ${player.username}`);
                                            }
                                        } catch (error) {
                                            console.error(`❌ Failed to remove voice permissions for ${player.username}:`, error);
                                        }
                                    }
                                    console.log(`🔊 Voice channel preserved with ${confirmedPlayersData.length} confirmed players`);
                                }
                            }
                        } catch (error) {
                            console.error('❌ Failed to update voice channel permissions:', error);
                        }
                    }
                    
                    // Update database
                    await storage.updateSession(sessionId, {
                        currentPlayers: confirmedPlayersData,
                        status: 'waiting',
                        confirmedPlayers: [],
                        updatedAt: new Date()
                    });
                    
                    // Update the session message
                    await updateSessionMessage(currentSession);
                    
                    console.log(`🔄 Session ${sessionId.slice(-6)} back to waiting with ${confirmedPlayersData.length}/${currentSession.playersNeeded} confirmed players`);
                }
            }, 2 * 60 * 1000);
        }

        // Update the session message
        await updateSessionMessage(session);

        console.log(`🎮 User ${interaction.user.username} joined ${gameDisplayName} session ${sessionId.slice(-6)}`);

    } catch (error) {
        console.error('❌ Error in handleJoinSession:', error);
        
        if (!interaction.replied) {
            await interaction.editReply({
                content: '❌ **Failed to join session!**\n\nSomething went wrong. Please try again.',
            }).catch(console.error);
        }
    }
}

// Handle user leaving session - optimized for instant response  
async function handleLeaveSession(interaction, sessionId) {
    try {
        const session = activeSessions.get(sessionId);
        const userId = interaction.user.id;
        
        // Fast validation checks first - no defer needed for errors
        if (!session) {
            return interaction.reply({
                content: '❌ **Session not found!**\n\nThis LFG session may have expired or been deleted.',
                flags: 64
            });
        }

        // Check if user is in this session
        const playerIndex = session.currentPlayers.findIndex(player => player.id === userId);
        if (playerIndex === -1) {
            const gameDisplayName = games.find(g => g.value === session.game)?.name || session.game;
            return interaction.reply({
                content: `❌ **You're not in this ${gameDisplayName} session!**\n\n🎮 Use the **Join Session** button to join this session first.`,
                flags: 64
            });
        }
        
        // Only defer for database operations
        await interaction.deferReply({ flags: 64 });

        // Remove user from session
        session.currentPlayers.splice(playerIndex, 1);

        // Update database
        await storage.updateSession(sessionId, {
            currentPlayers: session.currentPlayers,
            updatedAt: new Date()
        });

        // Remove user session tracking
        await storage.removeUserSession(userId);

        // Remove voice channel access for the leaving player
        if (session.voiceChannelId) {
            try {
                const guild = client.guilds.cache.get(session.guildId);
                if (guild) {
                    const voiceChannel = guild.channels.cache.get(session.voiceChannelId);
                    const member = await guild.members.fetch(userId);
                    
                    if (voiceChannel && member) {
                        await voiceChannel.permissionOverwrites.delete(member, 'Player left LFG session');
                        console.log(`🔒 Removed voice channel access for ${interaction.user.username}`);
                    }
                }
            } catch (error) {
                console.error(`❌ Failed to remove voice channel access for ${interaction.user.username}:`, error);
            }
        }

        const gameDisplayName = games.find(g => g.value === session.game)?.name || session.game;

        await interaction.editReply({
            content: `✅ **Successfully left ${gameDisplayName} session!**\n\n` +
                    '🔍 You can now join other sessions or create your own.',
        });

        // If this was the session creator leaving, end the session
        if (userId === session.creatorId) {
            console.log(`👤 Session creator left session ${sessionId.slice(-6)}, ending session...`);
            await endLFGSession(sessionId, 'creator_left');
            return;
        }

        // Update session status if it's no longer full
        if (session.currentPlayers.length < session.playersNeeded && (session.status === 'full' || session.status === 'confirmation')) {
            session.status = 'waiting';
            session.confirmedPlayers = [];
            await storage.updateSession(sessionId, { 
                status: 'waiting',
                confirmedPlayers: []
            });
        }

        // If session becomes empty, clean it up
        if (session.currentPlayers.length === 0) {
            console.log(`🧹 Session ${sessionId.slice(-6)} is now empty, cleaning up...`);
            await endLFGSession(sessionId, 'empty');
            return;
        }

        // Update the session message
        await updateSessionMessage(session);

        console.log(`🚪 User ${interaction.user.username} left ${gameDisplayName} session ${sessionId.slice(-6)}`);

    } catch (error) {
        console.error('❌ Error in handleLeaveSession:', error);
        
        if (!interaction.replied) {
            await interaction.editReply({
                content: '❌ **Failed to leave session!**\n\nSomething went wrong. Please try again.',
            }).catch(console.error);
        }
    }
}

// Handle ready confirmation - optimized for instant response
async function handleReadyConfirmation(interaction, sessionId) {
    try {
        const session = activeSessions.get(sessionId);
        
        // Fast validation first
        if (!session) {
            return interaction.reply({
                content: '❌ **Session not found!**\n\nThis LFG session may have expired or been deleted.',
                flags: 64
            });
        }
        
        // Only defer for database operations
        await interaction.deferReply({ flags: 64 });

        const userId = interaction.user.id;

        // Check if user is in this session
        if (!session.currentPlayers.some(player => player.id === userId)) {
            const gameDisplayName = games.find(g => g.value === session.game)?.name || session.game;
            return interaction.editReply({
                content: `❌ **You're not in this ${gameDisplayName} session!**\n\n🎮 You must be part of the session to confirm readiness.`,
            });
        }

        // Initialize confirmedPlayers if not exists
        if (!session.confirmedPlayers) {
            session.confirmedPlayers = [];
        }

        // Add to confirmed players if not already confirmed
        if (!session.confirmedPlayers.includes(userId)) {
            session.confirmedPlayers.push(userId);
            await storage.updateSession(sessionId, {
                confirmedPlayers: session.confirmedPlayers,
                updatedAt: new Date()
            });
        }

        const gameDisplayName = games.find(g => g.value === session.game)?.name || session.game;
        
        await interaction.editReply({
            content: `✅ **You're ready for ${gameDisplayName}!**\n\n` +
                    `🎯 Confirmed players: ${session.confirmedPlayers.length}/${session.currentPlayers.length}\n` +
                    '⏳ Waiting for all players to confirm...',
        });

        // Check if all players are ready
        if (session.confirmedPlayers.length >= session.currentPlayers.length) {
            console.log(`🎯 All players confirmed for session ${sessionId.slice(-6)}!`);
            session.status = 'ready';
            await storage.updateSession(sessionId, { status: 'ready' });
            
            // Clear all timeouts for this confirmed session
            if (sessionTimeouts.has(sessionId)) {
                clearTimeout(sessionTimeouts.get(sessionId));
                sessionTimeouts.delete(sessionId);
                console.log(`⏹️ Cleared timeout for confirmed session ${sessionId.slice(-6)}`);
            }

            // Send ready notification to each player's DMs
            await sendReadyNotificationDMs(session, gameDisplayName);
            
            // Now start monitoring voice channel for cleanup since session is ready
            if (session.voiceChannelId) {
                startEmptyChannelMonitoring(session.voiceChannelId);
                console.log(`🔍 Started monitoring voice channel ${session.voiceChannelId} for cleanup`);
            }
        }

        // Update the session message
        await updateSessionMessage(session);

        console.log(`✅ User ${interaction.user.username} confirmed ready for session ${sessionId.slice(-6)}`);

    } catch (error) {
        console.error('❌ Error in handleReadyConfirmation:', error);
        
        if (!interaction.replied) {
            await interaction.editReply({
                content: '❌ **Failed to confirm readiness!**\n\nSomething went wrong. Please try again.',
            }).catch(console.error);
        }
    }
}

// Handle not ready confirmation - optimized for instant response  
async function handleNotReadyConfirmation(interaction, sessionId) {
    try {
        const session = activeSessions.get(sessionId);
        
        // Fast validation first
        if (!session) {
            return interaction.reply({
                content: '❌ **Session not found!**\n\nThis LFG session may have expired or been deleted.',
                flags: 64
            });
        }
        
        // Only defer for database operations
        await interaction.deferReply({ flags: 64 });

        const userId = interaction.user.id;

        // Check if user is in this session
        if (!session.currentPlayers.some(player => player.id === userId)) {
            const gameDisplayName = games.find(g => g.value === session.game)?.name || session.game;
            return interaction.editReply({
                content: `❌ **You're not in this ${gameDisplayName} session!**\n\n🎮 You must be part of the session to change readiness.`,
            });
        }

        // Initialize confirmedPlayers if not exists
        if (!session.confirmedPlayers) {
            session.confirmedPlayers = [];
        }

        // Remove from confirmed players
        session.confirmedPlayers = session.confirmedPlayers.filter(id => id !== userId);
        await storage.updateSession(sessionId, {
            confirmedPlayers: session.confirmedPlayers,
            updatedAt: new Date()
        });

        const gameDisplayName = games.find(g => g.value === session.game)?.name || session.game;
        
        await interaction.editReply({
            content: `⏸️ **You're not ready for ${gameDisplayName}**\n\n` +
                    `🎯 Confirmed players: ${session.confirmedPlayers.length}/${session.currentPlayers.length}\n` +
                    '⏳ Use the Ready button when you\'re ready to play.',
        });

        // Update the session message
        await updateSessionMessage(session);

        console.log(`⏸️ User ${interaction.user.username} marked not ready for session ${sessionId.slice(-6)}`);

    } catch (error) {
        console.error('❌ Error in handleNotReadyConfirmation:', error);
        
        if (!interaction.replied) {
            await interaction.editReply({
                content: '❌ **Failed to update readiness!**\n\nSomething went wrong. Please try again.',
            }).catch(console.error);
        }
    }
}

// Notify session creator when their session expires
async function notifyCreatorOfExpiredSession(session) {
    try {
        const gameDisplayName = games.find(g => g.value === session.game)?.name || session.game;
        const user = await client.users.fetch(session.creatorId);
        
        const embed = new EmbedBuilder()
            .setColor(0xff6b6b)
            .setTitle('⏰ Your LFG Session Expired')
            .setDescription(`Your **${gameDisplayName}** session ran out of time without finding enough players.`)
            .addFields(
                {
                    name: '🎮 Session Details',
                    value: `**Game:** ${gameDisplayName}\n**Mode:** ${session.gamemode}\n**Players Found:** ${session.currentPlayers.length}/${session.playersNeeded}`,
                    inline: false
                },
                {
                    name: '💡 What happened?',
                    value: 'Your session was active for 20 minutes but didn\'t fill up with enough players.',
                    inline: false
                },
                {
                    name: '🔄 Try Again',
                    value: 'Create a new session with `/lfg` to find teammates!\n\n**Tips:**\n• Try different game modes\n• Post during peak hours\n• Consider reducing player count',
                    inline: false
                }
            )
            .setFooter({ text: 'Party Up! - Premium LFG Service' })
            .setTimestamp();

        await user.send({
            embeds: [embed]
        });
        
        console.log(`📬 Sent session expiration DM to ${user.username} for ${gameDisplayName} session`);
        
    } catch (error) {
        console.error('❌ Failed to send session expiration DM:', error);
    }
}

// End LFG session and cleanup
async function endLFGSession(sessionId, reason = 'manual') {
    try {
        const session = activeSessions.get(sessionId);
        if (!session) {
            console.log(`⚠️ Attempted to end non-existent session: ${sessionId}`);
            return;
        }

        console.log(`🛑 Ending LFG session ${sessionId.slice(-6)} (reason: ${reason})`);

        // Send DM to session creator if session expired with no players (prevent duplicates)
        if (reason === 'expired' && !session.expiredNotificationSent) {
            session.expiredNotificationSent = true;
            await notifyCreatorOfExpiredSession(session);
        }

        // Clean up voice channel if it exists
        if (session.voiceChannelId) {
            try {
                const guild = client.guilds.cache.get(session.guildId);
                if (guild) {
                    const voiceChannel = guild.channels.cache.get(session.voiceChannelId);
                    if (voiceChannel) {
                        console.log(`🗑️ Deleting voice channel: ${voiceChannel.name}`);
                        await voiceChannel.delete('LFG session ended');
                        
                        // Check if category is now empty and clean it up
                        if (voiceChannel.parent) {
                            await cleanupEmptyCategory(voiceChannel.parent);
                        }
                    }
                }
            } catch (error) {
                console.error(`❌ Failed to delete voice channel for session ${sessionId}:`, error);
            }
        }

        // Remove user session tracking for all participants
        for (const player of session.currentPlayers) {
            await storage.removeUserSession(player.id);
        }

        // Remove session creator tracking
        userCreatedSessions.delete(session.creatorId);

        // Update database to mark session as inactive
        await storage.deleteSession(sessionId);

        // Remove from active sessions
        activeSessions.delete(sessionId);

        // Clear any timeouts and intervals
        if (sessionTimeouts.has(sessionId)) {
            clearTimeout(sessionTimeouts.get(sessionId));
            sessionTimeouts.delete(sessionId);
        }
        
        if (sessionUpdateIntervals.has(sessionId)) {
            clearInterval(sessionUpdateIntervals.get(sessionId));
            sessionUpdateIntervals.delete(sessionId);
        }
        
        // Clean up voice channel usage tracking
        if (session.voiceChannelId && voiceChannelUsage.has(session.voiceChannelId)) {
            voiceChannelUsage.delete(session.voiceChannelId);
        }

        // Update the session message to show it's ended
        try {
            const guild = client.guilds.cache.get(session.guildId);
            if (guild) {
                const channel = guild.channels.cache.get(session.channelId);
                if (channel && session.messageId) {
                    const message = await channel.messages.fetch(session.messageId);
                    if (message) {
                        const gameDisplayName = games.find(g => g.value === session.game)?.name || session.game;
                        const reasonText = reason === 'expired' ? 'automatically ended' : 
                                          reason === 'players_finished' ? 'completed - all players left voice chat' : 
                                          'closed by creator';
                        const createdTime = new Date(session.createdAt).getTime();
                        const duration = Math.floor((Date.now() - createdTime) / (1000 * 60));
                        
                        const embed = new EmbedBuilder()
                            .setTitle(`🚫 LFG Session Terminated`)
                            .setColor(0xe74c3c)
                            .setDescription(`👤 **Session ${reasonText}**`)
                            .addFields(
                                {
                                    name: '🎮 Session Statistics',
                                    value: `**Game:** ${gameDisplayName}\n**Mode:** ${session.gamemode}\n**Duration:** ${duration > 0 ? `${duration} minute${duration !== 1 ? 's' : ''}` : 'Just now'}\n**Status:** ${reason === 'expired' ? '⏰ Expired' : reason === 'players_finished' ? '✅ Game Completed' : '🛑 Terminated by creator'}`,
                                    inline: true
                                },
                                {
                                    name: '🛠️ Cleanup Actions',
                                    value: '• Voice channel deleted\n• Permissions revoked\n• Session data cleared\n• Resources freed',
                                    inline: true
                                }
                            )
                            .addFields({
                                name: '🎮 Create a new session anytime with `/lfg`',
                                value: '🏆 **Party Up! - Premium LFG Service**',
                                inline: false
                            })
                            .setFooter({ text: `Session #${sessionId.slice(-6)} • Party Up! Premium LFG Service | ${new Date().toLocaleDateString('en-GB', { day: '2-digit', month: '2-digit', year: 'numeric' })}, ${new Date().toLocaleTimeString('en-GB', { hour: '2-digit', minute: '2-digit' })}` })
                            .setTimestamp();

                        await message.edit({
                            embeds: [embed],
                            components: []
                        });
                    }
                }
            }
        } catch (error) {
            console.error(`❌ Failed to update ended session message:`, error);
        }

        console.log(`✅ Successfully ended session ${sessionId.slice(-6)}`);
        
        // Update bot status to reflect session removal
        updateBotStatus();

    } catch (error) {
        console.error(`❌ Error ending session ${sessionId}:`, error);
    }
}

// Start monitoring empty voice channel for cleanup
function startEmptyChannelMonitoring(channelId) {
    emptyChannelTimestamps.set(channelId, Date.now());
}

// Stop monitoring voice channel
function stopEmptyChannelMonitoring(channelId) {
    emptyChannelTimestamps.delete(channelId);
}

// Start real-time timer for session updates
function startRealTimeTimer(session) {
    const sessionId = session.id;
    
    // Clear existing interval if any
    if (sessionUpdateIntervals.has(sessionId)) {
        clearInterval(sessionUpdateIntervals.get(sessionId));
    }
    
    // Start updating every 10 seconds
    const intervalId = setInterval(async () => {
        const currentSession = activeSessions.get(sessionId);
        if (!currentSession) {
            // Session no longer exists, clear interval
            clearInterval(intervalId);
            sessionUpdateIntervals.delete(sessionId);
            return;
        }
        
        // Check if session has expired (but NOT if it's confirmed/ready)
        if (currentSession.status !== 'ready') {
            const createdTime = new Date(currentSession.createdAt).getTime();
            const currentTime = Date.now();
            const elapsedTime = currentTime - createdTime;
            const remainingTime = Math.max(0, (20 * 60 * 1000) - elapsedTime);
            
            if (remainingTime <= 0) {
                // Session expired, end it
                console.log(`⏰ Real-time timer detected session ${sessionId.slice(-6)} expired`);
                clearInterval(intervalId);
                sessionUpdateIntervals.delete(sessionId);
                await endLFGSession(sessionId, 'expired');
                return;
            }
        } else {
            // Session is confirmed - no timeout, only end when VC empty or manually ended
            console.log(`🎯 Session ${sessionId.slice(-6)} is confirmed - no timeout applied`);
        }
        
        // Update session message with current timer
        await updateSessionMessage(currentSession);
    }, 10000); // Update every 10 seconds
    
    sessionUpdateIntervals.set(sessionId, intervalId);
}

// Restart session expiration timer
function restartSessionTimer(sessionId) {
    // Clear existing timeout
    if (sessionTimeouts.has(sessionId)) {
        clearTimeout(sessionTimeouts.get(sessionId));
    }
    
    // Update session creation time to reset the 20-minute timer
    const session = activeSessions.get(sessionId);
    if (session) {
        session.createdAt = new Date().toISOString();
        
        // Only set timeout if session is not ready/confirmed
        if (session.status !== 'ready') {
            const timeoutId = setTimeout(async () => {
                console.log(`⏰ Session ${sessionId.slice(-6)} expired`);
                await endLFGSession(sessionId, 'expired');
            }, 20 * 60 * 1000); // 20 minutes
            
            sessionTimeouts.set(sessionId, timeoutId);
        } else {
            // Session is confirmed - clear any existing timeout
            console.log(`🎯 Cleared timeout for confirmed session ${sessionId.slice(-6)}`);
        }
        
        // Update database with new creation time
        storage.updateSession(sessionId, { 
            createdAt: new Date(),
            updatedAt: new Date() 
        }).catch(console.error);
        
        console.log(`🔄 Restarted 20-minute timer for session ${sessionId.slice(-6)}`);
    }
}

// Clean up empty categories
async function cleanupEmptyCategory(category) {
    try {
        if (!category || category.children.cache.size > 0) {
            return; // Category not empty
        }

        console.log(`🗑️ Cleaning up empty category: ${category.name}`);
        await category.delete('Empty game category cleanup');
        console.log(`✅ Deleted empty category: ${category.name}`);

    } catch (error) {
        console.error(`❌ Failed to cleanup category ${category?.name}:`, error);
    }
}

// Cleanup expired sessions and empty channels
async function cleanupExpiredSessions() {
    try {
        const now = Date.now();
        const sessionsToEnd = [];

        // Check for expired sessions (but NOT confirmed/ready sessions)
        for (const [sessionId, session] of activeSessions) {
            // Never expire confirmed sessions - they only end when VC empty or manually ended
            if (session.status === 'ready') {
                console.log(`🎯 Skipping confirmed session ${sessionId.slice(-6)} - no timeout`);
                continue;
            }
            
            const sessionAge = now - new Date(session.createdAt).getTime();
            const maxAge = 20 * 60 * 1000; // 20 minutes

            if (sessionAge > maxAge) {
                console.log(`⏰ Session ${sessionId.slice(-6)} expired (${Math.round(sessionAge / 60000)} minutes old)`);
                sessionsToEnd.push(sessionId);
            }
        }

        // End expired sessions
        for (const sessionId of sessionsToEnd) {
            await endLFGSession(sessionId, 'expired');
        }

        // Check for empty voice channels and end associated sessions
        for (const [channelId, timestamp] of emptyChannelTimestamps) {
            const emptyDuration = now - timestamp;
            const maxEmptyTime = 300000; // 5 minutes

            if (emptyDuration > maxEmptyTime) {
                try {
                    const channel = client.channels.cache.get(channelId);
                    if (channel && channel.members.size === 0) {
                        console.log(`🗑️ Voice channel ${channel.name} empty for 5 minutes - players finished playing`);
                        
                        // Find the session associated with this voice channel
                        const associatedSession = Array.from(activeSessions.values()).find(session => 
                            session.voiceChannelId === channelId
                        );
                        
                        // Check if voice channel was ever used
                        const wasChannelUsed = voiceChannelUsage.get(channelId) || false;
                        
                        if (associatedSession) {
                            // Only end session if it was actively used and has been empty for a while
                            // This gives players time to rejoin or finish their game
                            if (wasChannelUsed) {
                                console.log(`🎮 Ending session ${associatedSession.id.slice(-6)} because players finished playing and left voice channel`);
                                await endLFGSession(associatedSession.id, 'players_finished');
                            } else {
                                // If channel was never used, only end if session is also old
                                const sessionAge = now - new Date(associatedSession.createdAt).getTime();
                                if (sessionAge > 10 * 60 * 1000) { // 10 minutes minimum before ending unused sessions
                                    console.log(`⏰ Ending session ${associatedSession.id.slice(-6)} because voice channel was never used after 10 minutes`);
                                    await endLFGSession(associatedSession.id, 'expired');
                                } else {
                                    console.log(`⏳ Voice channel ${channel.name} unused but session is still young, keeping it active`);
                                    emptyChannelTimestamps.delete(channelId); // Reset the timer
                                }
                            }
                        } else {
                            // No associated session, just clean up the channel
                            console.log(`🗑️ Cleaning up orphaned voice channel: ${channel.name}`);
                            const category = channel.parent;
                            await channel.delete('Orphaned voice channel cleanup');
                            
                            // Clean up category if now empty
                            if (category) {
                                await cleanupEmptyCategory(category);
                            }
                        }
                        
                        // Clean up voice channel usage tracking
                        voiceChannelUsage.delete(channelId);
                        
                        emptyChannelTimestamps.delete(channelId);
                    } else {
                        // Channel has members, stop monitoring
                        emptyChannelTimestamps.delete(channelId);
                    }
                } catch (error) {
                    console.error(`❌ Error cleaning up channel ${channelId}:`, error);
                    emptyChannelTimestamps.delete(channelId);
                }
            }
        }

    } catch (error) {
        console.error('❌ Error in cleanup function:', error);
    }
}

// Save session data to database before shutdown
async function saveSessionData() {
    try {
        console.log('💾 Saving session data to database...');
        
        for (const [sessionId, session] of activeSessions) {
            await storage.updateSession(sessionId, {
                currentPlayers: session.currentPlayers,
                status: session.status,
                voiceChannelId: session.voiceChannelId,
                updatedAt: new Date()
            });
        }
        
        console.log(`✅ Saved ${activeSessions.size} sessions to database`);
    } catch (error) {
        console.error('❌ Error saving session data:', error);
    }
}

// Load session data from database on startup
async function loadSessionData() {
    try {
        console.log('💾 Loading persistent sessions from database...');
        
        const dbSessions = await storage.getActiveSessions();
        console.log(`📋 Found ${dbSessions.length} active sessions in database`);
        
        let restoredSessions = 0;
        let cleanedSessions = 0;
        
        for (const dbSession of dbSessions) {
            // Check if session is expired
            const sessionAge = Date.now() - new Date(dbSession.createdAt).getTime();
            const maxAge = 20 * 60 * 1000; // 20 minutes
            
            if (sessionAge > maxAge) {
                // Session expired, mark as inactive
                await storage.deleteSession(dbSession.id);
                cleanedSessions++;
                continue;
            }
            
            // Restore session to memory
            const session = {
                id: dbSession.id,
                creatorId: dbSession.creatorId,
                guildId: dbSession.guildId,
                channelId: dbSession.channelId,
                messageId: dbSession.messageId,
                game: dbSession.game,
                gamemode: dbSession.gamemode,
                playersNeeded: dbSession.playersNeeded,
                info: dbSession.info,
                status: dbSession.status,
                currentPlayers: dbSession.currentPlayers || [],
                confirmedPlayers: dbSession.confirmedPlayers || [],
                voiceChannelId: dbSession.voiceChannelId,
                confirmationStartTime: dbSession.confirmationStartTime,
                createdAt: dbSession.createdAt,
                updatedAt: dbSession.updatedAt
            };
            
            activeSessions.set(session.id, session);
            userCreatedSessions.set(session.creatorId, session.id);
            
            // Start real-time timer for restored session
            startRealTimeTimer(session);
            
            // Restore user session tracking
            for (const player of session.currentPlayers) {
                await storage.setUserSession(player.id, session.id);
            }
            
            restoredSessions++;
        }
        
        // Load guild settings
        console.log('📋 Loading guild settings...');
        try {
            const allSettings = await db.select().from(guildSettings);
            for (const settings of allSettings) {
                guildSettingsCache.set(settings.guildId, settings);
            }
        } catch (error) {
            console.error('❌ Error loading guild settings:', error);
        }
        console.log(`📋 Loaded settings for ${guildSettingsCache.size} guilds`);
        
        console.log('✅ Session restoration complete:');
        console.log(`   🔄 Restored: ${restoredSessions} active sessions`);
        console.log(`   🧹 Cleaned: ${cleanedSessions} expired sessions`);
        
    } catch (error) {
        console.error('❌ Error loading session data:', error);
    }
}

// Dynamic status updater - shows servers with active gaming sessions
function updateBotStatus() {
    try {
        if (!client.isReady()) return;
        
        // Count servers with active sessions
        const serversWithSessions = new Set();
        for (const session of activeSessions.values()) {
            if (session.status === 'waiting' || session.status === 'confirming') {
                serversWithSessions.add(session.guildId);
            }
        }
        
        const activeServerCount = serversWithSessions.size;
        const totalSessions = activeSessions.size;
        
        let statusText;
        if (activeServerCount === 0) {
            statusText = `${client.guilds.cache.size} servers | Ready for gaming! 🎮`;
        } else if (activeServerCount === 1) {
            statusText = `Managing ${totalSessions} gaming session${totalSessions === 1 ? '' : 's'} across ${activeServerCount} server 🎯`;
        } else {
            statusText = `Managing ${totalSessions} gaming sessions across ${activeServerCount} servers 🎮`;
        }
        
        client.user.setActivity(statusText, { 
            type: 3 // WATCHING
        });
        
    } catch (error) {
        console.error('❌ Error updating bot status:', error);
    }
}

// Discord event handlers
client.once('ready', async () => {
    console.log(`🚀 ${client.user.tag} Bot is online! Logged in as ${client.user.tag}`);
    console.log(`🎮 Serving ${client.guilds.cache.size} servers with premium LFG features`);
    
    // Load persistent session data
    await loadSessionData();
    
    // Set initial status and start status updater
    updateBotStatus();
    
    // Update status every 30 seconds
    setInterval(updateBotStatus, 30000);
    
    // Register slash commands
    const commands = [
        new SlashCommandBuilder()
            .setName('lfg')
            .setDescription('Create a Looking for Group session')
            .addStringOption(option =>
                option.setName('game')
                    .setDescription('Select the game you want to play')
                    .setRequired(true)
                    .addChoices(...games))
            .addStringOption(option =>
                option.setName('gamemode')
                    .setDescription('Select the game mode')
                    .setRequired(true)
                    .setAutocomplete(true))
            .addIntegerOption(option =>
                option.setName('players')
                    .setDescription('Number of players needed (including yourself)')
                    .setRequired(true)
                    .setMinValue(2)
                    .setMaxValue(10))
            .addStringOption(option =>
                option.setName('info')
                    .setDescription('Additional information about your session')
                    .setRequired(false)
                    .setMaxLength(200)),
        
        new SlashCommandBuilder()
            .setName('quickjoin')
            .setDescription('Instantly join an available LFG session')
            .addStringOption(option =>
                option.setName('game')
                    .setDescription('Game you want to join')
                    .setRequired(true)
                    .addChoices(...games))
            .addStringOption(option =>
                option.setName('gamemode')
                    .setDescription('Game mode you want to join')
                    .setRequired(true)
                    .setAutocomplete(true)),
        
        new SlashCommandBuilder()
            .setName('endlfg')
            .setDescription('End your current LFG session'),
        
        new SlashCommandBuilder()
            .setName('leavelfg')
            .setDescription('Leave your current LFG session'),
        
        new SlashCommandBuilder()
            .setName('help')
            .setDescription('Show bot commands and features'),
        
        new SlashCommandBuilder()
            .setName('embed')
            .setDescription('Create a custom embed message')
            .addStringOption(option =>
                option.setName('title')
                    .setDescription('Title of the embed')
                    .setRequired(true))
            .addStringOption(option =>
                option.setName('description')
                    .setDescription('Description text for the embed')
                    .setRequired(true))
            .addStringOption(option =>
                option.setName('color')
                    .setDescription('Embed color (hex code like #FF0000 or color name)')
                    .setRequired(false)),

        new SlashCommandBuilder()
            .setName('setchannel')
            .setDescription('Set the channel where LFG commands can be used (Admin only)')
            .addChannelOption(option =>
                option.setName('channel')
                    .setDescription('The channel to allow LFG commands in')
                    .setRequired(false))
    ];

    try {
        console.log('Started refreshing application (/) commands.');
        await client.application.commands.set(commands);
        console.log('Successfully reloaded application (/) commands.');
    } catch (error) {
        console.error('Error registering commands:', error);
    }
    
    console.log('🎯 Bot ready and operational!');
});

// Handle autocomplete interactions
client.on('interactionCreate', async (interaction) => {
    if (!interaction.isAutocomplete()) return;

    try {
        if (interaction.commandName === 'lfg' || interaction.commandName === 'quickjoin') {
            const focusedOption = interaction.options.getFocused(true);
            
            if (focusedOption.name === 'gamemode') {
                const selectedGame = interaction.options.getString('game');
                const modes = gameModes[selectedGame] || [];
                
                const filtered = modes.filter(mode =>
                    mode.toLowerCase().includes(focusedOption.value.toLowerCase())
                );

                await interaction.respond(
                    filtered.slice(0, 25).map(mode => ({ name: mode, value: mode }))
                );
            }
        }
    } catch (error) {
        console.error('❌ Error in autocomplete interaction:', error);
        // Autocomplete errors should be handled silently to avoid spamming logs
        // The interaction may have already timed out
    }
});

// Handle slash command interactions with enhanced error handling
client.on('interactionCreate', async (interaction) => {
    if (!interaction.isChatInputCommand()) return;

    try {
        if (interaction.commandName === 'lfg') {
            await handleLFGCommand(interaction);
        } else if (interaction.commandName === 'quickjoin') {
            await handleQuickJoinCommand(interaction);
        } else if (interaction.commandName === 'endlfg') {
            await handleEndLFGCommand(interaction);
        } else if (interaction.commandName === 'leavelfg') {
            await handleLeaveLFGCommand(interaction);
        } else if (interaction.commandName === 'help') {
            await handleHelpCommand(interaction);
        } else if (interaction.commandName === 'embed') {
            await handleEmbedCommand(interaction);
        } else if (interaction.commandName === 'setchannel') {
            await handleSetChannelCommand(interaction);
        }
    } catch (error) {
        console.error(`❌ Error handling command ${interaction.commandName}:`, error);
        
        try {
            if (!interaction.replied && !interaction.deferred) {
                await interaction.reply({
                    content: '❌ **Something went wrong!**\n\nPlease try again. If the problem persists, contact support.',
                    flags: 64
                });
            } else if (interaction.deferred && !interaction.replied) {
                await interaction.editReply({
                    content: '❌ **Something went wrong!**\n\nPlease try again. If the problem persists, contact support.'
                });
            }
        } catch (replyError) {
            console.error('❌ Critical: Failed to send error response:', replyError);
        }
    }
});

// Handle button interactions with enhanced error handling
client.on('interactionCreate', async (interaction) => {
    if (!interaction.isButton()) return;

    const [action, sessionId] = interaction.customId.split('_');

    try {
        if (action === 'join') {
            await handleJoinSession(interaction, sessionId);
        } else if (action === 'leave') {
            await handleLeaveSession(interaction, sessionId);
        } else if (action === 'ready') {
            await handleReadyConfirmation(interaction, sessionId);
        } else if (action === 'notready') {
            await handleNotReadyConfirmation(interaction, sessionId);
        }
    } catch (error) {
        console.error(`❌ Error handling button interaction ${action}:`, error);
        
        try {
            if (!interaction.replied && !interaction.deferred) {
                await interaction.reply({
                    content: '❌ **Action failed!**\n\nPlease try again.',
                    flags: 64
                });
            } else if (interaction.deferred && !interaction.replied) {
                await interaction.editReply({
                    content: '❌ **Action failed!**\n\nPlease try again.'
                });
            }
        } catch (replyError) {
            console.error('❌ Critical: Failed to send button error response:', replyError);
        }
    }
});

// Handle voice state updates for channel monitoring
client.on('voiceStateUpdate', async (oldState, newState) => {
    try {
        // Check if someone left a voice channel
        if (oldState.channelId && oldState.channelId !== newState.channelId) {
            const oldChannel = oldState.channel;
            
            // Check if user left an LFG voice channel - automatically remove them from session
            if (oldChannel) {
                const associatedSession = Array.from(activeSessions.values()).find(session => 
                    session.voiceChannelId === oldChannel.id
                );
                
                if (associatedSession) {
                    const userId = oldState.id;
                    const playerIndex = associatedSession.currentPlayers.findIndex(player => player.id === userId);
                    
                    if (playerIndex !== -1) {
                        // Remove user from LFG session when they disconnect from voice
                        associatedSession.currentPlayers.splice(playerIndex, 1);
                        
                        // Update database
                        await storage.updateSession(associatedSession.id, {
                            currentPlayers: associatedSession.currentPlayers,
                            updatedAt: new Date()
                        });
                        
                        // Remove user session tracking
                        await storage.removeUserSession(userId);
                        
                        console.log(`🚪 ${oldState.member.user.username} disconnected from voice and was removed from session ${associatedSession.id.slice(-6)}`);
                        
                        // Update session status if it's no longer full
                        if (associatedSession.currentPlayers.length < associatedSession.playersNeeded && 
                            (associatedSession.status === 'full' || associatedSession.status === 'confirmation')) {
                            associatedSession.status = 'waiting';
                            associatedSession.confirmedPlayers = [];
                            await storage.updateSession(associatedSession.id, { 
                                status: 'waiting',
                                confirmedPlayers: []
                            });
                        }
                        
                        // Check if voice channel is now completely empty (only bots remain)
                        const humanMembersInVoice = oldChannel.members.filter(member => !member.user.bot).size;
                        
                        if (humanMembersInVoice === 0) {
                            console.log(`🧹 Voice channel is now completely empty, ending session ${associatedSession.id.slice(-6)}`);
                            await endLFGSession(associatedSession.id, 'voice_empty');
                            return;
                        }

                        // If session creator left but others remain in voice, keep session alive
                        if (userId === associatedSession.creatorId) {
                            console.log(`👤 Session creator left voice channel, but keeping session ${associatedSession.id.slice(-6)} alive for remaining players (${humanMembersInVoice} still in voice)`);
                            // Optionally transfer session ownership to the next player
                            if (associatedSession.currentPlayers.length > 0) {
                                const newCreator = associatedSession.currentPlayers[0];
                                associatedSession.creatorId = newCreator.id;
                                userCreatedSessions.delete(userId);
                                userCreatedSessions.set(newCreator.id, associatedSession.id);
                                await storage.updateSession(associatedSession.id, {
                                    creatorId: newCreator.id,
                                    updatedAt: new Date()
                                });
                                console.log(`👑 Session ownership transferred to ${newCreator.username}`);
                            }
                        }
                        
                        // Update the session embed
                        await updateSessionMessage(associatedSession);
                    }
                }
            }
            
            // Monitor empty channels for cleanup
            if (oldChannel && oldChannel.members.size === 0) {
                // Channel is now empty, wait 2 minutes before starting monitoring
                // This gives players time to rejoin without triggering cleanup
                setTimeout(() => {
                    // Double check if channel is still empty after 2 minutes
                    const channel = client.channels.cache.get(oldChannel.id);
                    if (channel && channel.members.size === 0) {
                        startEmptyChannelMonitoring(oldChannel.id);
                        console.log(`⏰ Started monitoring empty voice channel ${channel.name} for cleanup`);
                    }
                }, 2 * 60 * 1000); // Wait 2 minutes before starting monitoring
            }
        }

        // Check if someone joined a voice channel
        if (newState.channelId && newState.channelId !== oldState.channelId) {
            const newChannel = newState.channel;
            if (newChannel) {
                // Channel has members, stop monitoring for cleanup
                stopEmptyChannelMonitoring(newChannel.id);
                
                // Mark voice channel as used if it's being tracked
                if (voiceChannelUsage.has(newChannel.id)) {
                    voiceChannelUsage.set(newChannel.id, true);
                    console.log(`🎮 Voice channel ${newChannel.name} is now being used by players`);
                }
            }
        }
    } catch (error) {
        console.error('❌ Error in voice state update handler:', error);
    }
});

// 🎮 Handle LFG Command
async function handleLFGCommand(interaction) {
    try {
        await interaction.deferReply();

        const game = interaction.options.getString('game');
        const gamemode = interaction.options.getString('gamemode');
        const playersNeeded = interaction.options.getInteger('players');
        const info = interaction.options.getString('info');
        const userId = interaction.user.id;
        const guildId = interaction.guild.id;
        const channelId = interaction.channel.id;

        // Check if LFG commands are allowed in this channel
        if (!isLFGChannelAllowed(guildId, channelId)) {
            const guildSettings = guildSettingsCache.get(guildId);
            const allowedChannel = guildSettings?.lfgChannelId ? interaction.guild.channels.cache.get(guildSettings.lfgChannelId) : null;
            const channelMention = allowedChannel ? `<#${allowedChannel.id}>` : 'the designated LFG channel';
            
            return interaction.editReply({
                content: `❌ **Wrong Channel!**\n\n🚫 LFG commands can only be used in ${channelMention}\n💡 Ask an admin to use \`/setchannel\` to change the allowed channel.`
            });
        }

        // Check if user already has an active session
        if (userCreatedSessions.has(userId)) {
            return interaction.editReply({
                content: '❌ **You already have an active LFG session!**\n\n' +
                        '🎮 You can only create one session at a time\n' +
                        '💡 Use `/endlfg` to end your current session first'
            });
        }

        // Check if user is already in any session as a participant
        const participantSession = Array.from(activeSessions.values()).find(session => 
            session.currentPlayers.some(player => player.id === userId)
        );

        if (participantSession) {
            const gameDisplayName = games.find(g => g.value === participantSession.game)?.name || participantSession.game;
            return interaction.editReply({
                content: '❌ **You\'re already in an LFG session!**\n\n' +
                        `🎮 Currently in: **${gameDisplayName}** - ${participantSession.gamemode}\n` +
                        '💡 Leave that session before creating a new one'
            });
        }

        // Validate gamemode for selected game
        if (!gameModes[game] || !gameModes[game].includes(gamemode)) {
            return interaction.editReply({
                content: '❌ **Invalid game mode!**\n\nPlease select a valid game mode for the chosen game.'
            });
        }

        // Check bot permissions before creating session
        if (!hasRequiredPermissions(interaction.guild, interaction.member)) {
            return interaction.editReply({
                content: getPermissionErrorMessage()
            });
        }

        // Create session
        const sessionId = generateSessionId();
        const session = {
            id: sessionId,
            creatorId: userId,
            guildId: guildId,
            channelId: channelId,
            messageId: null,
            game: game,
            gamemode: gamemode,
            playersNeeded: playersNeeded,
            info: info,
            status: 'waiting',
            currentPlayers: [{
                id: userId,
                username: interaction.user.username,
                joinedAt: new Date().toISOString()
            }],
            confirmedPlayers: [],
            voiceChannelId: null,
            confirmationStartTime: null,
            createdAt: new Date(),
            updatedAt: new Date()
        };

        // Save to database
        await storage.createSession(session);

        // Store in memory
        activeSessions.set(sessionId, session);
        userCreatedSessions.set(userId, sessionId);

        // Track user session
        await storage.setUserSession(userId, sessionId);
        
        // Update bot status to reflect new session
        updateBotStatus();

        // Create and send embed with game image
        const { embed, attachment } = createLFGEmbedWithAttachment(session);
        const buttons = createLFGButtons(sessionId, session);

        const messagePayload = {
            embeds: [embed],
            components: [buttons]
        };

        // Add attachment if available
        if (attachment) {
            messagePayload.files = [attachment];
        }

        const message = await interaction.editReply(messagePayload);

        // Update session with message ID
        session.messageId = message.id;
        await storage.updateSession(sessionId, { messageId: message.id });

        // Create voice channel immediately for better UX
        try {
            await startVoiceChannelCreation(session);
            console.log(`🔊 Voice channel created immediately for session ${sessionId.slice(-6)}`);
        } catch (error) {
            console.error(`❌ Failed to create voice channel for new session ${sessionId.slice(-6)}:`, error);
        }

        const gameDisplayName = games.find(g => g.value === game)?.name || game;
        console.log(`🎮 New LFG session created: ${gameDisplayName} - ${gamemode} by ${interaction.user.username} (${sessionId.slice(-6)})`);

        // Set timeout for session expiration (only for unconfirmed sessions)
        const timeoutId = setTimeout(async () => {
            const currentSession = activeSessions.get(sessionId);
            if (currentSession && currentSession.status !== 'ready') {
                console.log(`⏰ Session ${sessionId.slice(-6)} expired`);
                await endLFGSession(sessionId, 'expired');
            } else {
                console.log(`🎯 Session ${sessionId.slice(-6)} is confirmed - timeout cancelled`);
            }
        }, 20 * 60 * 1000); // 20 minutes

        sessionTimeouts.set(sessionId, timeoutId);
        
        // Start real-time timer updates
        startRealTimeTimer(session);

    } catch (error) {
        console.error('❌ Error in handleLFGCommand:', error);
        
        try {
            if (!interaction.replied && !interaction.deferred) {
                await interaction.reply({
                    content: '❌ **Failed to create LFG session!**\n\nPlease try again. If the problem persists, contact support.',
                    flags: 64
                });
            } else if (interaction.deferred && !interaction.replied) {
                await interaction.editReply({
                    content: '❌ **Failed to create LFG session!**\n\nPlease try again. If the problem persists, contact support.'
                });
            }
        } catch (replyError) {
            console.error('❌ Failed to send error response:', replyError);
        }
    }
}

// 🚀 Handle Quick Join Command
async function handleQuickJoinCommand(interaction) {
    try {
        const game = interaction.options.getString('game');
        const gamemode = interaction.options.getString('gamemode');
        const userId = interaction.user.id;
        const guildId = interaction.guild.id;
        const channelId = interaction.channel.id;

        // Check if LFG commands are allowed in this channel
        if (!isLFGChannelAllowed(guildId, channelId)) {
            const guildSettings = guildSettingsCache.get(guildId);
            const allowedChannel = guildSettings?.lfgChannelId ? interaction.guild.channels.cache.get(guildSettings.lfgChannelId) : null;
            const channelMention = allowedChannel ? `<#${allowedChannel.id}>` : 'the designated LFG channel';
            
            return interaction.reply({
                content: `❌ **Wrong Channel!**\n\n🚫 LFG commands can only be used in ${channelMention}\n💡 Ask an admin to use \`/setchannel\` to change the allowed channel.`,
                flags: 64
            });
        }
        
        // Check if user is already in a session
        const existingUserSession = userCreatedSessions.get(userId);
        if (existingUserSession) {
            return interaction.reply({
                content: '❌ **You\'re already in an LFG session!**\n\n' +
                        '🎮 You can only be in one session at a time\n' +
                        '💡 Use `/endlfg` to leave your current session first',
                flags: 64
            });
        }
        
        // Check if user is in any session as a participant
        const participantSession = Array.from(activeSessions.values()).find(session => 
            session.currentPlayers.some(player => player.id === userId)
        );
        
        if (participantSession) {
            return interaction.reply({
                content: '❌ **You\'re already in an LFG session!**\n\n' +
                        `🎮 Currently in: **${participantSession.game}** - ${participantSession.gamemode}\n` +
                        '💡 Leave your current session before using Quick Join',
                flags: 64
            });
        }
        
        // Find available sessions for the specified game and gamemode
        const availableSessions = Array.from(activeSessions.values()).filter(session => 
            session.guildId === guildId &&
            session.game === game &&
            session.gamemode === gamemode &&
            session.currentPlayers.length < session.playersNeeded &&
            session.status === 'waiting'
        );
        
        if (availableSessions.length === 0) {
            const gameDisplayName = games.find(g => g.value === game)?.name || game;
            return interaction.reply({
                content: `❌ **No available ${gameDisplayName} sessions found!**\n\n` +
                        `🔍 **Game:** ${gameDisplayName} - ${gamemode}\n` +
                        '💡 Create your own session with `/lfg` or try a different game/mode',
                flags: 64
            });
        }
        
        // Sort by creation time and pick the oldest available session
        availableSessions.sort((a, b) => new Date(a.createdAt) - new Date(b.createdAt));
        const targetSession = availableSessions[0];
        
        // Add user to the session
        targetSession.currentPlayers.push({
            id: userId,
            username: interaction.user.username,
            joinedAt: new Date().toISOString()
        });
        
        // Update database
        await storage.updateSession(targetSession.id, {
            currentPlayers: targetSession.currentPlayers,
            updatedAt: new Date()
        });
        
        // Track user session
        await storage.setUserSession(userId, targetSession.id);
        
        // Restart the 20-minute session timer since someone joined
        restartSessionTimer(targetSession.id);
        
        const gameDisplayName = games.find(g => g.value === game)?.name || game;
        
        await interaction.reply({
            content: `✅ **Quick Join successful!**\n\n` +
                    `🎮 **Game:** ${gameDisplayName} - ${gamemode}\n` +
                    `👥 **Players:** ${targetSession.currentPlayers.length}/${targetSession.playersNeeded}\n` +
                    `👤 **Session Creator:** <@${targetSession.creatorId}>\n` +
                    `🆔 **Session ID:** ${targetSession.id.slice(-6)}`,
            flags: 64
        });
        
        // Add new player to existing voice channel if it exists
        if (targetSession.voiceChannelId) {
            try {
                const guild = client.guilds.cache.get(targetSession.guildId);
                if (guild) {
                    const voiceChannel = guild.channels.cache.get(targetSession.voiceChannelId);
                    const member = await guild.members.fetch(userId);
                    
                    if (voiceChannel && member) {
                        // Add permission for new player to access voice channel
                        await voiceChannel.permissionOverwrites.create(member, {
                            ViewChannel: true,
                            Connect: true
                        }, 'Player joined LFG session via Quick Join');
                        console.log(`🔊 Added voice channel access for ${interaction.user.username} via Quick Join`);
                    }
                }
            } catch (error) {
                console.error(`❌ Failed to add voice channel access for ${interaction.user.username}:`, error);
            }
        }

        // Check if session is now full for completion
        if (targetSession.currentPlayers.length >= targetSession.playersNeeded) {
            console.log(`🎯 Quick Join filled session ${targetSession.id.slice(-6)}! Starting confirmation phase...`);
            targetSession.status = 'confirmation';
            targetSession.confirmedPlayers = [];
            await storage.updateSession(targetSession.id, { 
                status: 'confirmation',
                confirmedPlayers: []
            });
            
            // Send confirmation message to channel
            await sendConfirmationMessage(targetSession);
            
            // Start confirmation timer (2 minutes)
            setTimeout(async () => {
                const currentSession = activeSessions.get(targetSession.id);
                if (currentSession && currentSession.status === 'confirmation') {
                    console.log(`⏰ Confirmation timeout for session ${targetSession.id.slice(-6)} - keeping confirmed players and continuing search`);
                    
                    // Keep only confirmed players
                    const confirmedPlayersList = currentSession.confirmedPlayers || [];
                    const confirmedPlayersData = currentSession.currentPlayers.filter(player => 
                        confirmedPlayersList.includes(player.id)
                    );
                    
                    // Remove unconfirmed players from user session tracking
                    const unconfirmedPlayers = currentSession.currentPlayers.filter(player => 
                        !confirmedPlayersList.includes(player.id)
                    );
                    for (const player of unconfirmedPlayers) {
                        await storage.removeUserSession(player.id);
                    }
                    
                    // Update session with only confirmed players and set back to waiting
                    currentSession.currentPlayers = confirmedPlayersData;
                    currentSession.status = 'waiting';
                    currentSession.confirmedPlayers = [];
                    
                    // Update voice channel permissions to remove unconfirmed players
                    if (currentSession.voiceChannelId && unconfirmedPlayers.length > 0) {
                        try {
                            const guild = client.guilds.cache.get(currentSession.guildId);
                            if (guild) {
                                const voiceChannel = guild.channels.cache.get(currentSession.voiceChannelId);
                                if (voiceChannel) {
                                    // Remove permissions for unconfirmed players
                                    for (const player of unconfirmedPlayers) {
                                        try {
                                            const member = await guild.members.fetch(player.id);
                                            if (member) {
                                                await voiceChannel.permissionOverwrites.delete(member, 'Player did not confirm readiness');
                                                console.log(`🔒 Removed voice channel access for ${player.username}`);
                                            }
                                        } catch (error) {
                                            console.error(`❌ Failed to remove voice permissions for ${player.username}:`, error);
                                        }
                                    }
                                    console.log(`🔊 Voice channel preserved with ${confirmedPlayersData.length} confirmed players`);
                                }
                            }
                        } catch (error) {
                            console.error('❌ Failed to update voice channel permissions:', error);
                        }
                    }
                    
                    // Update database
                    await storage.updateSession(targetSession.id, {
                        currentPlayers: confirmedPlayersData,
                        status: 'waiting',
                        confirmedPlayers: [],
                        updatedAt: new Date()
                    });
                    
                    // Update the session message
                    await updateSessionMessage(currentSession);
                    
                    console.log(`🔄 Session ${targetSession.id.slice(-6)} back to waiting with ${confirmedPlayersData.length}/${currentSession.playersNeeded} confirmed players`);
                }
            }, 2 * 60 * 1000);
        }
        
        console.log(`🚀 Quick Join: ${interaction.user.username} joined ${gameDisplayName} session #${targetSession.id.slice(-6)}`);
        
    } catch (error) {
        console.error('Error in handleQuickJoinCommand:', error);
        
        if (!interaction.replied) {
            await interaction.reply({
                content: '❌ **Quick Join failed!**\n\nSomething went wrong while trying to join a session. Please try again or use `/lfg` to create your own session.',
                flags: 64
            }).catch(console.error);
        }
    }
}

// Enhanced bot startup with retry logic for Render hosting
async function startBot(retryCount = 0) {
    const maxStartupRetries = 5;
    
    try {
        console.log('🚀 Starting bot initialization...');
        
        // Ensure database is ready before starting Discord client
        await ensureDatabaseTables();
        
        // Start Discord client with production-grade error handling
        console.log('🔌 Connecting to Discord...');
        await client.login(process.env.DISCORD_TOKEN);
        console.log('🎉 Bot initialization completed successfully!');
        
        // Setup health monitoring
        setupHealthMonitoring();
        
    } catch (error) {
        console.error('❌ Failed to start bot:', error);
        
        if (retryCount < maxStartupRetries) {
            const delay = Math.min(5000 * Math.pow(2, retryCount), 30000);
            console.log(`🔄 Retrying bot startup (${retryCount + 1}/${maxStartupRetries}) in ${delay/1000}s...`);
            await new Promise(resolve => setTimeout(resolve, delay));
            return startBot(retryCount + 1);
        }
        
        console.error('🔍 Check your environment variables:');
        console.error('  - DISCORD_TOKEN (bot token)');
        console.error('  - DATABASE_URL (PostgreSQL connection)');
        console.error('🔄 Attempting graceful shutdown...');
        
        // Attempt to close any open connections before exit
        try {
            if (pool) {
                console.log('🗃️ Closing database pool...');
                await pool.end();
            }
            if (server) {
                console.log('🌐 Closing HTTP server...');
                server.close();
            }
        } catch (cleanupError) {
            console.error('Error during cleanup:', cleanupError);
        }
        
        process.exit(1);
    }
}

// Health monitoring system
function setupHealthMonitoring() {
    let lastDiscordPing = Date.now();
    let lastDbQuery = Date.now();
    
    // Monitor Discord connection health
    const discordHealthCheck = setInterval(async () => {
        try {
            if (!client.isReady()) {
                console.warn('⚠️ Discord client not ready - attempting reconnection');
                if (!isShuttingDown) {
                    handleReconnection();
                }
            } else {
                lastDiscordPing = Date.now();
            }
        } catch (error) {
            console.error('❌ Discord health check failed:', error);
        }
    }, 30000); // Check every 30 seconds
    
    // Monitor database connection health
    const dbHealthCheck = setInterval(async () => {
        try {
            await pool.query('SELECT 1');
            lastDbQuery = Date.now();
        } catch (error) {
            console.error('❌ Database health check failed:', error);
            // Database will automatically reconnect via pool
        }
    }, 60000); // Check every minute
    
    // Cleanup intervals on shutdown
    process.on('exit', () => {
        clearInterval(discordHealthCheck);
        clearInterval(dbHealthCheck);
    });
    
    console.log('🏥 Health monitoring system active');
}

// 🛑 Handle End LFG Command
async function handleEndLFGCommand(interaction) {
    try {
        await interaction.deferReply({ flags: 64 });

        const userId = interaction.user.id;
        const sessionId = userCreatedSessions.get(userId);

        if (!sessionId) {
            return interaction.editReply({
                content: '❌ **You don\'t have an active LFG session!**\n\n💡 Create a session with `/lfg` first.',
            });
        }

        const session = activeSessions.get(sessionId);
        if (!session) {
            // Clean up orphaned user session
            userCreatedSessions.delete(userId);
            await storage.removeUserSession(userId);
            
            return interaction.editReply({
                content: '❌ **Session not found!**\n\nYour session may have already expired.',
            });
        }

        await endLFGSession(sessionId, 'manual');

        const gameDisplayName = games.find(g => g.value === session.game)?.name || session.game;
        
        await interaction.editReply({
            content: `✅ **Successfully ended your ${gameDisplayName} session!**\n\n🔍 You can now create a new session or join others.`,
        });

        console.log(`🛑 User ${interaction.user.username} manually ended session ${sessionId.slice(-6)}`);

    } catch (error) {
        console.error('❌ Error in handleEndLFGCommand:', error);
        
        if (!interaction.replied) {
            await interaction.editReply({
                content: '❌ **Failed to end session!**\n\nPlease try again.',
            }).catch(console.error);
        }
    }
}

// Handle leave LFG command
async function handleLeaveLFGCommand(interaction) {
    try {
        await interaction.deferReply({ flags: 64 });

        const userId = interaction.user.id;

        // Find which session the user is currently in
        let userSession = null;
        let sessionId = null;

        // Check if user created a session
        const createdSessionId = userCreatedSessions.get(userId);
        if (createdSessionId && activeSessions.has(createdSessionId)) {
            userSession = activeSessions.get(createdSessionId);
            sessionId = createdSessionId;
        } else {
            // Check if user is a participant in any session
            for (const [id, session] of activeSessions.entries()) {
                if (session.currentPlayers.some(player => player.id === userId)) {
                    userSession = session;
                    sessionId = id;
                    break;
                }
            }
        }

        if (!userSession) {
            return interaction.editReply({
                content: '❌ **You\'re not in any LFG session!**\n\n💡 Join a session first or create one with `/lfg`.',
            });
        }

        // Check if user is in this session
        const playerIndex = userSession.currentPlayers.findIndex(player => player.id === userId);
        if (playerIndex === -1) {
            return interaction.editReply({
                content: '❌ **You\'re not in any LFG session!**\n\n💡 Join a session first or create one with `/lfg`.',
            });
        }

        // Remove user from session
        userSession.currentPlayers.splice(playerIndex, 1);

        // Update database
        await storage.updateSession(sessionId, {
            currentPlayers: userSession.currentPlayers,
            updatedAt: new Date()
        });

        // Remove user session tracking
        await storage.removeUserSession(userId);

        const gameDisplayName = games.find(g => g.value === userSession.game)?.name || userSession.game;

        await interaction.editReply({
            content: `✅ **Successfully left ${gameDisplayName} session!**\n\n` +
                    '🔍 You can now join other sessions or create your own.',
        });

        // If this was the session creator leaving, end the session
        if (userId === userSession.creatorId) {
            console.log(`👤 Session creator left session ${sessionId.slice(-6)}, ending session...`);
            await endLFGSession(sessionId, 'creator_left');
            return;
        }

        // Remove from userCreatedSessions if they were the creator
        if (userCreatedSessions.get(userId) === sessionId) {
            userCreatedSessions.delete(userId);
        }

        // Update session status if it's no longer full
        if (userSession.currentPlayers.length < userSession.playersNeeded && (userSession.status === 'full' || userSession.status === 'confirmation')) {
            userSession.status = 'waiting';
            userSession.confirmedPlayers = [];
            await storage.updateSession(sessionId, { 
                status: 'waiting',
                confirmedPlayers: []
            });
        }

        // If session becomes empty, clean it up
        if (userSession.currentPlayers.length === 0) {
            console.log(`🧹 Session ${sessionId.slice(-6)} is now empty, cleaning up...`);
            await endLFGSession(sessionId, 'empty');
            return;
        }

        // Update the session message
        await updateSessionMessage(userSession);

        console.log(`🚪 User ${interaction.user.username} left ${gameDisplayName} session ${sessionId.slice(-6)} via command`);

    } catch (error) {
        console.error('❌ Error in handleLeaveLFGCommand:', error);
        
        if (!interaction.replied) {
            await interaction.editReply({
                content: '❌ **Failed to leave session!**\n\nSomething went wrong. Please try again.',
            }).catch(console.error);
        }
    }
}

// 📖 Handle Help Command
async function handleHelpCommand(interaction) {
    try {
        const embed = new EmbedBuilder()
            .setTitle('🎮 LFG Bot - Commands & Features')
            .setColor(0x3498db)
            .setDescription('**Looking for Group (LFG) Bot** helps you find teammates and organize gaming sessions!')
            .addFields(
                {
                    name: '🚀 Main Commands',
                    value: '`/lfg` - Create a new LFG session\n' +
                           '`/quickjoin` - Instantly join an available session\n' +
                           '`/leavelfg` - Leave your current LFG session\n' +
                           '`/endlfg` - End your current LFG session (creators only)\n' +
                           '`/setchannel` - Set LFG channel restriction (Admins only)\n' +
                           '`/embed` - Create custom embed messages\n' +
                           '`/help` - Show this help message'
                },
                {
                    name: '🎯 How It Works',
                    value: '1️⃣ Create a session with `/lfg`\n' +
                           '2️⃣ Others join with the **Join Session** button\n' +
                           '3️⃣ When full, a private voice channel is created\n' +
                           '4️⃣ Play together and have fun!'
                },
                {
                    name: '🎮 Supported Games',
                    value: '• Valorant • Fortnite • Brawlhalla\n' +
                           '• The Finals • Roblox • Minecraft\n' +
                           '• Marvel Rivals • Rocket League\n' +
                           '• Apex Legends • Call of Duty • Overwatch'
                },
                {
                    name: '✨ Features',
                    value: '• **Private voice channels** for your team\n' +
                           '• **Quick Join** for instant matchmaking\n' +
                           '• **Auto cleanup** after sessions end\n' +
                           '• **Multi-game support** with game modes'
                },
                {
                    name: '⚙️ Tips',
                    value: '• You can only be in **one session** at a time\n' +
                           '• Sessions auto-expire after **20 minutes**\n' +
                           '• Use **Quick Join** for faster matchmaking\n' +
                           '• Voice channels auto-delete when empty\n' +
                           '• Admins can use `/setchannel` to restrict LFG commands to specific channels'
                }
            )
            .setFooter({ text: 'LFG Bot • Premium Gaming Communities' })
            .setTimestamp();

        await interaction.reply({
            embeds: [embed],
            flags: 64
        });

    } catch (error) {
        console.error('❌ Error in handleHelpCommand:', error);
        
        if (!interaction.replied) {
            await interaction.reply({
                content: '❌ **Failed to show help!**\n\nPlease try again.',
                flags: 64
            }).catch(console.error);
        }
    }
}

// 📋 Handle Embed Command
async function handleEmbedCommand(interaction) {
    try {
        const title = interaction.options.getString('title');
        const description = interaction.options.getString('description');
        const colorOption = interaction.options.getString('color');
        
        // Parse color - default to blue if not provided or invalid
        let color = 0x3498db; // Default blue
        if (colorOption) {
            // Handle hex colors (with or without #)
            if (colorOption.startsWith('#')) {
                const hex = colorOption.slice(1);
                if (/^[0-9A-F]{6}$/i.test(hex)) {
                    color = parseInt(hex, 16);
                }
            } else if (/^[0-9A-F]{6}$/i.test(colorOption)) {
                color = parseInt(colorOption, 16);
            } else {
                // Handle color names
                const colorNames = {
                    'red': 0xFF0000,
                    'green': 0x00FF00,
                    'blue': 0x0000FF,
                    'yellow': 0xFFFF00,
                    'purple': 0x800080,
                    'orange': 0xFFA500,
                    'pink': 0xFFC0CB,
                    'white': 0xFFFFFF,
                    'black': 0x000000,
                    'gray': 0x808080,
                    'grey': 0x808080
                };
                color = colorNames[colorOption.toLowerCase()] || 0x3498db;
            }
        }
        
        const embed = new EmbedBuilder()
            .setTitle(title)
            .setDescription(description)
            .setColor(color)
            .setTimestamp()
            .setFooter({ text: 'Custom Embed • LFG Bot' });
        
        await interaction.reply({
            embeds: [embed]
        });

    } catch (error) {
        console.error('❌ Error in handleEmbedCommand:', error);
        
        if (!interaction.replied) {
            await interaction.reply({
                content: '❌ **Failed to create embed!**\n\nPlease check your inputs and try again.',
                flags: 64
            }).catch(console.error);
        }
    }
}

// 📺 Handle Set Channel Command
async function handleSetChannelCommand(interaction) {
    try {
        await interaction.deferReply({ flags: 64 });

        // Check if user has admin permissions
        if (!interaction.member.permissions.has(PermissionFlagsBits.Administrator)) {
            return interaction.editReply({
                content: '❌ **Access Denied!**\n\n🔐 Only administrators can set the LFG channel.\n💡 Ask a server admin to run this command.'
            });
        }

        const guildId = interaction.guild.id;
        const targetChannel = interaction.options.getChannel('channel');

        if (!targetChannel) {
            // Show current setting if no channel provided
            const currentSettings = guildSettingsCache.get(guildId);
            if (currentSettings?.lfgChannelId) {
                const channel = interaction.guild.channels.cache.get(currentSettings.lfgChannelId);
                const channelName = channel ? `<#${channel.id}>` : 'Unknown Channel';
                return interaction.editReply({
                    content: `⚙️ **Current LFG Channel**\n\n📍 **Channel:** ${channelName}\n\n💡 Use \`/setchannel channel:#your-channel\` to change it.`
                });
            } else {
                return interaction.editReply({
                    content: '⚙️ **No LFG Channel Set**\n\n❌ LFG commands can be used in any channel\n💡 Use \`/setchannel channel:#your-channel\` to restrict LFG commands to a specific channel.'
                });
            }
        }

        // Validate that the target channel is a text channel
        if (targetChannel.type !== 0) { // GuildText channel type
            return interaction.editReply({
                content: '❌ **Invalid Channel Type!**\n\n📝 Please select a text channel for LFG commands.'
            });
        }

        // Update guild settings in database and cache
        const settings = {
            guildId: guildId,
            lfgChannelId: targetChannel.id
        };

        await storage.createGuildSettings(settings);
        guildSettingsCache.set(guildId, settings);

        return interaction.editReply({
            content: `✅ **LFG Channel Updated!**\n\n📍 **Channel:** <#${targetChannel.id}>\n\n🎮 Users can now only use \`/lfg\` and \`/quickjoin\` in this channel.`
        });

    } catch (error) {
        console.error('❌ Error in handleSetChannelCommand:', error);
        
        if (!interaction.replied) {
            await interaction.editReply({
                content: '❌ **Failed to set channel!**\n\nPlease try again.',
            }).catch(console.error);
        }
    }
}

// Schedule cleanup task every minute
cron.schedule('* * * * *', () => {
    cleanupExpiredSessions();
});

// Enhanced error handling and reconnection logic for production stability
let reconnectAttempts = 0;
const maxReconnectAttempts = 10;
let isShuttingDown = false;

client.on('error', (error) => {
    console.error('❌ Discord client error:', error);
    if (!isShuttingDown) {
        console.log('🔄 Attempting to reconnect...');
        handleReconnection();
    }
});

client.on('warn', (warning) => {
    console.warn('⚠️ Discord client warning:', warning);
});

client.on('shardError', (error, shardId) => {
    console.error(`❌ Shard ${shardId} error:`, error);
    if (!isShuttingDown) {
        handleReconnection();
    }
});

client.on('disconnect', () => {
    console.warn('🔌 Discord client disconnected');
    if (!isShuttingDown) {
        handleReconnection();
    }
});

client.on('reconnecting', () => {
    console.log('🔄 Discord client reconnecting...');
});

// Robust reconnection handler
async function handleReconnection() {
    if (isShuttingDown || reconnectAttempts >= maxReconnectAttempts) {
        console.error('🚫 Max reconnection attempts reached or shutting down');
        return;
    }
    
    reconnectAttempts++;
    const delay = Math.min(1000 * Math.pow(2, reconnectAttempts), 30000); // Exponential backoff, max 30s
    
    console.log(`🔄 Reconnection attempt ${reconnectAttempts}/${maxReconnectAttempts} in ${delay/1000}s...`);
    
    try {
        await new Promise(resolve => setTimeout(resolve, delay));
        
        if (client.isReady()) {
            console.log('✅ Discord client already connected');
            reconnectAttempts = 0;
            return;
        }
        
        await client.login(process.env.DISCORD_TOKEN);
        reconnectAttempts = 0;
        console.log('✅ Successfully reconnected to Discord');
        
    } catch (error) {
        console.error(`❌ Reconnection attempt ${reconnectAttempts} failed:`, error);
        if (reconnectAttempts < maxReconnectAttempts) {
            setTimeout(() => handleReconnection(), 5000);
        } else {
            console.error('🚫 All reconnection attempts failed. Manual intervention required.');
        }
    }
}

// Reset reconnection counter on successful ready event
client.on('ready', () => {
    reconnectAttempts = 0;
    console.log('✅ Bot ready - reconnection counter reset');
});

// Enhanced process monitoring and crash prevention
process.on('uncaughtException', (error) => {
    console.error('🚨 Uncaught Exception:', error);
    console.log('🔄 Attempting to continue operation...');
    // Don't exit - try to recover
});

process.on('unhandledRejection', (reason, promise) => {
    console.error('🚨 Unhandled Rejection at:', promise, 'reason:', reason);
    console.log('🔄 Attempting to continue operation...');
    // Don't exit - try to recover
});

// Memory monitoring and cleanup
setInterval(() => {
    const memUsage = process.memoryUsage();
    const memUsedMB = Math.round(memUsage.heapUsed / 1024 / 1024);
    
    if (memUsedMB > 200) { // Alert if using more than 200MB
        console.warn(`⚠️ High memory usage: ${memUsedMB}MB`);
        
        // Force garbage collection if available
        if (global.gc) {
            global.gc();
            console.log('🗑️ Forced garbage collection');
        }
    }
}, 300000); // Check every 5 minutes

// Register shutdown handlers for hosting environments
process.on('SIGINT', () => gracefulShutdown('SIGINT'));
process.on('SIGTERM', () => gracefulShutdown('SIGTERM'));
process.on('SIGUSR2', () => gracefulShutdown('SIGUSR2')); // For Render deployments

// Keep-alive mechanism for Render
const keepAliveInterval = setInterval(() => {
    if (!isShuttingDown) {
        // Simple keep-alive ping to prevent sleeping
        console.log('💓 Keep-alive heartbeat');
    }
}, 300000); // Every 5 minutes

// Auto-restart mechanism for critical failures
let criticalFailureCount = 0;
const maxCriticalFailures = 3;

function handleCriticalFailure(error) {
    criticalFailureCount++;
    console.error(`💥 Critical failure ${criticalFailureCount}/${maxCriticalFailures}:`, error);
    
    if (criticalFailureCount >= maxCriticalFailures) {
        console.error('🚨 Too many critical failures - manual intervention required');
        process.exit(1);
    } else {
        console.log('🔄 Attempting auto-recovery...');
        setTimeout(() => {
            if (!client.isReady()) {
                handleReconnection();
            }
        }, 10000);
    }
}

// Production-grade graceful shutdown handling
async function gracefulShutdown(signal) {
    console.log(`\n🛑 Received ${signal}, starting graceful shutdown...`);
    isShuttingDown = true;
    
    try {
        // Save active sessions to database
        if (activeSessions.size > 0) {
            console.log(`💾 Saving ${activeSessions.size} active sessions...`);
            await saveSessionData();
            console.log('✅ Sessions saved successfully');
        }
        
        // Close Discord client
        if (client.isReady()) {
            console.log('🔌 Closing Discord connection...');
            client.destroy();
        }
        
        // Close database pool
        console.log('🗃️ Closing database connections...');
        await pool.end();
        
        // Close HTTP server
        console.log('🌐 Closing HTTP server...');
        server.close();
        
        console.log('✅ Graceful shutdown completed');
        process.exit(0);
    } catch (error) {
        console.error('❌ Error during shutdown:', error);
        process.exit(1);
    }
}

startBot();
