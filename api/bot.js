import { Redis } from '@upstash/redis';

// ==========================================
// QUICK CONFIG (Change settings easily here)
// ==========================================
const CONFIG = {
  // Reaction spread window in minutes (default: 30 minutes)
  WINDOW_MINUTES: 60,

  // Minimum ratio of active bots that react per post (0.65 = 65%)
  MIN_BOT_RATIO: 0.65,

  // Chance to follow already-used emojis on the post (0.6 = 60%)
  SNOWBALL_CHANCE: 0.6,

  // Auto-cleanup TTL for queued posts in seconds (7200 = 2 hours)
  TTL_SECONDS: 7200,

  // Vercel serverless 10s limit safety budget in ms
  TIME_BUDGET_MS: 7500,

  // Max due posts inspected per cron run
  CRON_BATCH_LIMIT: 15,

  // Default 18+ channel emojis and weights (add/remove/adjust freely)
  EMOJIS: [
    { emoji: '❤️', weight: 32 },
    { emoji: '🔥', weight: 32 },
    { emoji: '🤤', weight: 14 },
    { emoji: '😍', weight: 10 },
    { emoji: '😘', weight: 6 },
    { emoji: '🥰', weight: 3 },
    { emoji: '👍', weight: 3 }
  ]
};
// ==========================================

const redis = Redis.fromEnv();

const QUEUE_KEY = 'reactor:queue';
const STATE_KEY = 'reactor:enabled';
const PANEL_KEY = 'reactor:panel_msg_id';

function getBotTokens() {
  const raw = process.env.BOT_TOKENS || '';
  return raw.split(',').map(t => t.trim()).filter(Boolean);
}

function getAdminId() {
  return String(process.env.ADMIN_ID || '').trim();
}

function getTodayKey() {
  const now = new Date();
  const yyyy = now.getUTCFullYear();
  const mm = String(now.getUTCMonth() + 1).padStart(2, '0');
  const dd = String(now.getUTCDate()).padStart(2, '0');
  return `reactor:stats:${yyyy}-${mm}-${dd}`;
}

function pickWeightedEmoji(currentCounts = {}) {
  const emojis = CONFIG.EMOJIS && CONFIG.EMOJIS.length > 0
    ? CONFIG.EMOJIS
    : [{ emoji: '❤️', weight: 1 }];

  const entries = Object.entries(currentCounts);
  if (entries.length > 0 && Math.random() < CONFIG.SNOWBALL_CHANCE) {
    entries.sort((a, b) => b[1] - a[1]);
    return entries[0][0];
  }

  const totalWeight = emojis.reduce((sum, item) => sum + Math.max(1, Number(item.weight || 1)), 0);
  let r = Math.random() * totalWeight;
  for (const item of emojis) {
    const w = Math.max(1, Number(item.weight || 1));
    if (r < w) return item.emoji;
    r -= w;
  }
  return emojis[0].emoji;
}

function shuffleArray(arr) {
  const copy = [...arr];
  for (let i = copy.length - 1; i > 0; i--) {
    const j = Math.floor(Math.random() * (i + 1));
    [copy[i], copy[j]] = [copy[j], copy[i]];
  }
  return copy;
}

function generateNaturalDelays(count) {
  const delays = [];
  const windowMs = Math.max(1, Number(CONFIG.WINDOW_MINUTES || 30)) * 60 * 1000;
  for (let i = 0; i < count; i++) {
    const u = Math.random();
    const curve = Math.pow(u, 1.75);
    const delayMs = Math.floor(curve * windowMs) + Math.floor(Math.random() * 15000);
    delays.push(delayMs);
  }
  return delays.sort((a, b) => a - b);
}

async function tgApi(token, method, body) {
  try {
    const res = await fetch(`https://api.telegram.org/bot${token}/${method}`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body)
    });
    return await res.json();
  } catch (err) {
    return { ok: false, description: err.message };
  }
}

async function schedulePostReactions(chatId, messageId, botTokens, isOldPost = false) {
  const postKey = `reactor:post:${chatId}:${messageId}`;

  const locked = await redis.set(`reactor:lock:${chatId}:${messageId}`, '1', { nx: true, ex: 120 });
  if (!locked && !isOldPost) return { queued: false, reason: 'duplicate' };

  const exists = await redis.exists(postKey);
  if (exists) return { queued: false, reason: 'already_queued' };

  const totalBots = botTokens.length;
  const ratio = Math.min(1, Math.max(0.1, Number(CONFIG.MIN_BOT_RATIO || 0.65)));
  const minBots = Math.max(1, Math.ceil(totalBots * ratio));
  const targetCount = totalBots <= 3
    ? totalBots
    : Math.floor(Math.random() * (totalBots - minBots + 1)) + minBots;

  const selectedBots = shuffleArray(botTokens).slice(0, targetCount);
  const delays = generateNaturalDelays(targetCount);
  const now = Date.now();
  const counts = {};

  const firstToken = selectedBots[0];
  const firstEmoji = pickWeightedEmoji(counts);
  counts[firstEmoji] = (counts[firstEmoji] || 0) + 1;

  await new Promise(r => setTimeout(r, Math.floor(Math.random() * 1200) + 600));
  const firstRes = await tgApi(firstToken, 'setMessageReaction', {
    chat_id: chatId,
    message_id: messageId,
    reaction: [{ type: 'emoji', emoji: firstEmoji }]
  });

  if (!firstRes.ok) {
    if (firstRes.description && firstRes.description.includes('message to react not found')) {
      return { queued: false, reason: 'not_found' };
    }
  } else {
    const todayKey = getTodayKey();
    await redis.incr(todayKey);
    await redis.expire(todayKey, 172800);
  }

  const remaining = [];
  for (let i = 1; i < selectedBots.length; i++) {
    const emoji = pickWeightedEmoji(counts);
    counts[emoji] = (counts[emoji] || 0) + 1;
    remaining.push({
      token: selectedBots[i],
      emoji,
      dueAt: now + delays[i]
    });
  }

  if (remaining.length > 0) {
    const postState = {
      chatId,
      messageId,
      tasks: remaining
    };
    await redis.set(postKey, JSON.stringify(postState), { ex: CONFIG.TTL_SECONDS });
    await redis.zadd(QUEUE_KEY, { score: remaining[0].dueAt, member: postKey });
  }

  return { queued: true, count: targetCount };
}

function buildPanelPayload(isEnabled, botCount, queuedCount, todayReacts, banner = '') {
  const header = banner ? `${banner}\n\n` : '';
  const statusText = isEnabled ? '🟢 ON' : '🔴 OFF';
  const btnText = isEnabled ? '🟢 Auto React: ON' : '🔴 Auto React: OFF';

  const text =
    `${header}` +
    `⚙️ *Reactor Control Panel*\n\n` +
    `🤖 *Active Bots:* \`${botCount}\`\n` +
    `⏳ *Queued Posts:* \`${queuedCount}\`\n` +
    `📊 *Today's Reacts:* \`${todayReacts}\`\n\n` +
    `• *Auto React:* ${statusText}`;

  const reply_markup = {
    inline_keyboard: [
      [{ text: btnText, callback_data: 'toggle_auto' }],
      [{ text: '🔄 Refresh', callback_data: 'refresh_panel' }]
    ]
  };

  return { text, parse_mode: 'Markdown', reply_markup };
}

async function renderControlPanel(masterToken, adminId, banner = '', forceNew = false) {
  const [enabledRaw, queuedCount, todayReactsRaw, savedMsgId] = await Promise.all([
    redis.get(STATE_KEY),
    redis.zcard(QUEUE_KEY),
    redis.get(getTodayKey()),
    redis.get(PANEL_KEY)
  ]);

  const isEnabled = enabledRaw === null ? true : String(enabledRaw) !== 'false';
  const botCount = getBotTokens().length;
  const todayReacts = Number(todayReactsRaw || 0);
  const payload = buildPanelPayload(isEnabled, botCount, queuedCount || 0, todayReacts, banner);

  if (!forceNew && savedMsgId) {
    const editRes = await tgApi(masterToken, 'editMessageText', {
      chat_id: adminId,
      message_id: Number(savedMsgId),
      ...payload
    });
    if (editRes.ok || (editRes.description && editRes.description.includes('message is not modified'))) {
      return;
    }
  }

  if (savedMsgId) {
    await tgApi(masterToken, 'deleteMessage', {
      chat_id: adminId,
      message_id: Number(savedMsgId)
    });
  }

  const sent = await tgApi(masterToken, 'sendMessage', {
    chat_id: adminId,
    ...payload
  });

  if (sent.ok && sent.result && sent.result.message_id) {
    await redis.set(PANEL_KEY, sent.result.message_id);
  }
}

function parseTelegramLink(text) {
  if (!text) return null;
  const privateMatch = text.match(/t\.me\/c\/(\d+)\/(\d+)/);
  if (privateMatch) {
    return { chatId: Number(`-100${privateMatch[1]}`), messageId: Number(privateMatch[2]) };
  }
  const publicMatch = text.match(/t\.me\/([a-zA-Z0-9_]{5,})\/(\d+)/);
  if (publicMatch) {
    return { chatId: `@${publicMatch[1]}`, messageId: Number(publicMatch[2]) };
  }
  return null;
}

export default async function handler(req, res) {
  const startTime = Date.now();
  const botTokens = getBotTokens();
  const adminId = getAdminId();
  const masterToken = botTokens[0];

  if (!masterToken) {
    return res.status(500).json({ error: 'Missing BOT_TOKENS' });
  }

  if (req.method === 'GET') {
    const enabledRaw = await redis.get(STATE_KEY);
    const isEnabled = enabledRaw === null ? true : String(enabledRaw) !== 'false';
    if (!isEnabled) {
      return res.status(200).json({ status: 'paused' });
    }

    const now = Date.now();
    const duePostKeys = await redis.zrange(QUEUE_KEY, 0, now, {
      byScore: true,
      offset: 0,
      count: CONFIG.CRON_BATCH_LIMIT
    });

    let processedReacts = 0;
    const todayKey = getTodayKey();

    for (const postKey of duePostKeys) {
      if (Date.now() - startTime > CONFIG.TIME_BUDGET_MS) break;

      const rawState = await redis.get(postKey);
      if (!rawState) {
        await redis.zrem(QUEUE_KEY, postKey);
        continue;
      }

      const state = typeof rawState === 'string' ? JSON.parse(rawState) : rawState;
      const dueTasks = [];
      const futureTasks = [];

      for (const task of state.tasks) {
        if (task.dueAt <= now) {
          dueTasks.push(task);
        } else {
          futureTasks.push(task);
        }
      }

      let postDeleted = false;

      for (let i = 0; i < dueTasks.length; i++) {
        if (Date.now() - startTime > CONFIG.TIME_BUDGET_MS) {
          futureTasks.unshift(...dueTasks.slice(i));
          break;
        }

        const task = dueTasks[i];
        const apiRes = await tgApi(task.token, 'setMessageReaction', {
          chat_id: state.chatId,
          message_id: state.messageId,
          reaction: [{ type: 'emoji', emoji: task.emoji }]
        });

        if (!apiRes.ok) {
          if (apiRes.description && apiRes.description.includes('message to react not found')) {
            postDeleted = true;
            break;
          }
        } else {
          processedReacts++;
        }

        await new Promise(r => setTimeout(r, Math.floor(Math.random() * 400) + 250));
      }

      if (postDeleted || futureTasks.length === 0) {
        await redis.del(postKey);
        await redis.zrem(QUEUE_KEY, postKey);
      } else {
        state.tasks = futureTasks;
        await redis.set(postKey, JSON.stringify(state), { ex: CONFIG.TTL_SECONDS });
        await redis.zadd(QUEUE_KEY, { score: futureTasks[0].dueAt, member: postKey });
      }
    }

    if (processedReacts > 0) {
      await redis.incrby(todayKey, processedReacts);
      await redis.expire(todayKey, 172800);
    }

    return res.status(200).json({
      ok: true,
      processed: processedReacts,
      elapsedMs: Date.now() - startTime
    });
  }

  if (req.method === 'POST') {
    const update = req.body || {};

    if (update.channel_post) {
      const enabledRaw = await redis.get(STATE_KEY);
      const isEnabled = enabledRaw === null ? true : String(enabledRaw) !== 'false';
      if (isEnabled) {
        const chatId = update.channel_post.chat.id;
        const messageId = update.channel_post.message_id;
        await schedulePostReactions(chatId, messageId, botTokens, false);
      }
      return res.status(200).json({ ok: true });
    }

    if (update.callback_query) {
      const cb = update.callback_query;
      const fromId = String(cb.from?.id || '');
      if (fromId !== adminId) {
        return res.status(200).json({ ok: true });
      }

      await tgApi(masterToken, 'answerCallbackQuery', { callback_query_id: cb.id });

      if (cb.data === 'toggle_auto') {
        const enabledRaw = await redis.get(STATE_KEY);
        const current = enabledRaw === null ? true : String(enabledRaw) !== 'false';
        await redis.set(STATE_KEY, String(!current));
        await renderControlPanel(masterToken, adminId, '', false);
      } else if (cb.data === 'refresh_panel') {
        await renderControlPanel(masterToken, adminId, '', false);
      }

      return res.status(200).json({ ok: true });
    }

    if (update.message && update.message.chat?.type === 'private') {
      const msg = update.message;
      const fromId = String(msg.from?.id || '');
      if (fromId !== adminId) {
        return res.status(200).json({ ok: true });
      }

      await tgApi(masterToken, 'deleteMessage', {
        chat_id: adminId,
        message_id: msg.message_id
      });

      const text = (msg.text || '').trim();

      if (text === '/settings' || text === '/start') {
        await renderControlPanel(masterToken, adminId, '', true);
        return res.status(200).json({ ok: true });
      }

      let target = null;
      if (msg.forward_origin && msg.forward_origin.type === 'channel') {
        target = {
          chatId: msg.forward_origin.chat.id,
          messageId: msg.forward_origin.message_id
        };
      } else if (msg.forward_from_chat && msg.forward_from_chat.type === 'channel') {
        target = {
          chatId: msg.forward_from_chat.id,
          messageId: msg.forward_from_message_id
        };
      } else {
        target = parseTelegramLink(text);
      }

      if (target) {
        const result = await schedulePostReactions(target.chatId, target.messageId, botTokens, true);
        let banner = '';
        if (result.queued) {
          banner = `✅ *Old post queued (${result.count} reacts)*`;
        } else if (result.reason === 'already_queued') {
          banner = `⚠️ *Already in queue*`;
        } else if (result.reason === 'not_found') {
          banner = `❌ *Post not found or bot not admin*`;
        }
        await renderControlPanel(masterToken, adminId, banner, false);
      }

      return res.status(200).json({ ok: true });
    }

    return res.status(200).json({ ok: true });
  }

  return res.status(405).json({ error: 'Method not allowed' });
}
