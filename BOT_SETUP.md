# Discord LFG Bot Setup Guide

## Required Discord Bot Permissions

Your bot MUST have these permissions in your Discord server:

### Essential Permissions:
✅ **Manage Channels** - Required to create voice channels and categories
✅ **Connect** - Required to access voice channels  
✅ **Use Slash Commands** - Required for all bot commands
✅ **Send Messages** - Required to send LFG announcements
✅ **Embed Links** - Required for rich LFG embeds

### How to Set Permissions:

1. Go to your Discord server settings
2. Click "Roles" 
3. Find your bot's role
4. Enable the permissions listed above
5. Make sure the bot role is positioned high enough in the role hierarchy

## Common Issues:

**"Bot lacks required permissions" error:**
- Check that "Manage Channels" permission is enabled
- Verify "Connect" permission is enabled
- Ensure bot role has sufficient hierarchy position

**Commands not appearing:**
- Make sure "Use Slash Commands" is enabled
- Wait up to 1 hour for Discord to sync commands
- Try typing `/` in a channel to see if commands appear

**Voice channels not creating:**
- Verify "Manage Channels" permission
- Check if bot has permissions in the specific category
- Ensure server isn't at Discord's channel limit

## Testing the Bot:

1. Use `/lfg` command in any text channel
2. Select a game, mode, and number of players
3. The bot should create a voice channel and LFG post
4. Test joining/leaving functionality with buttons

If you encounter any issues, check the bot logs for specific error messages about missing permissions.