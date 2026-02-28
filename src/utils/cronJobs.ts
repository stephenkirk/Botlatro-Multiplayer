import {
  addIsDecayToUsers,
  applyDecayToUsers,
  getSettings,
  getUserQueues,
  partyUtils,
  removeIsDecayFromUsers,
  removeUserFromQueue,
} from './queryDB'
import { createMatch } from './queueHelpers'
import { updateMatchCountChannel } from './matchHelpers'
import { pool } from '../db'
import * as fs from 'fs'
import * as path from 'path'
import { glob } from 'glob'
import { client } from '../client'

// delete old parties every 5 minutes
export async function partyDeleteCronJob() {
  setInterval(
    async () => {
      const parties = await partyUtils.listAllParties()
      const now = new Date()

      parties.map(async (party) => {
        // delete parties older than 24 hours
        const createdAt = new Date(party.created_at)
        const ageInMinutes = (now.getTime() - createdAt.getTime()) / (1000 * 60)
        if (ageInMinutes > 24 * 60) {
          // 24 hours
          console.log(
            `Deleting party ${party.name} (ID: ${party.id}) - reason: Older than 24 hours (${ageInMinutes.toFixed(2)} minutes)`,
          )
          await partyUtils.deleteParty(party.id)
        }

        // delete parties with no members
        else {
          const members = await partyUtils.getPartyUserList(party.id, true)
          if (!members || members.length === 0) {
            console.log(
              `Deleting party ${party.name} (ID: ${party.id}) - reason: No members`,
            )
            await partyUtils.deleteParty(party.id)
          }
        }
      })
    },
    5 * 60 * 1000,
  ) // 5 minutes in milliseconds
}

const MATCH_CREATION_COOLDOWN_MS = 5000
let lastMatchCreationTime = 0

// increment elo search globally across all queues
export async function incrementEloCronJobAllQueues() {
  const speedDefault = 2
  let isRunning = false

  setInterval(async () => {
    // Skip this iteration if the previous one is still running
    if (isRunning) {
      return
    }

    isRunning = true
    try {
      // Fetch all queued users with their queue settings in a single query
      // instead of N+1 individual queries per user
      const allCandidates = await pool.query(`
        SELECT
          u.user_id,
          u.queue_id,
          u.elo,
          u.current_elo_range,
          u.queue_join_time,
          q.elo_search_increment,
          q.elo_search_start,
          q.instaqueue_min,
          q.instaqueue_max
        FROM queue_users u
        JOIN queues q ON u.queue_id = q.id
        WHERE u.queue_join_time IS NOT NULL
          AND q.locked = false
          AND u.elo IS NOT NULL
      `)

      if (allCandidates.rowCount === 0) return

      // Group rows by queue and extract settings
      const queueGroups: Record<
        number,
        {
          increment: number
          start: number
          instaqueueMin: number
          instaqueueMax: number
          rows: typeof allCandidates.rows
        }
      > = {}

      for (const row of allCandidates.rows) {
        if (!queueGroups[row.queue_id]) {
          queueGroups[row.queue_id] = {
            increment: row.elo_search_increment || 1,
            start: row.elo_search_start || 0,
            instaqueueMin: row.instaqueue_min,
            instaqueueMax: row.instaqueue_max,
            rows: [],
          }
        }
        queueGroups[row.queue_id].rows.push(row)
      }

      // Collect all elo range updates for a single bulk UPDATE
      const bulkUserIds: string[] = []
      const bulkQueueIds: number[] = []
      const bulkNewRanges: number[] = []

      for (const [queueIdStr, group] of Object.entries(queueGroups)) {
        const queueId = parseInt(queueIdStr)
        const { increment, start, instaqueueMin, instaqueueMax, rows } = group

        const candidates: {
          range: number
          userId: string
          elo: number
          queueId: number
          priorityQueueId: number | null
          timeInQueue: string
        }[] = []

        for (const row of rows) {
          const currentRange = row.current_elo_range || 0
          const newRange = (currentRange ?? start) + increment

          bulkUserIds.push(row.user_id)
          bulkQueueIds.push(queueId)
          bulkNewRanges.push(newRange)

          const joinTime = new Date(row.queue_join_time)
          const timeSpent = Math.floor(joinTime.getTime() / 1000)

          candidates.push({
            range: newRange,
            userId: row.user_id,
            elo: row.elo,
            queueId,
            priorityQueueId: null,
            timeInQueue: `<t:${timeSpent}:R>`,
          })
        }

        // find best pair within this queue
        let bestPair: { userId: string; elo: number; queueId: number }[] = []
        let minDiff = Infinity

        for (let i = 0; i < candidates.length; i++) {
          for (let j = i + 1; j < candidates.length; j++) {
            const diff = Math.abs(candidates[i].elo - candidates[j].elo)

            // If both players are within the configured instaqueue range, match them immediately
            // Owen requested this - Jeff
            const bothInInstaQueueRange =
              candidates[i].elo >= instaqueueMin &&
              candidates[i].elo <= instaqueueMax &&
              candidates[j].elo >= instaqueueMin &&
              candidates[j].elo <= instaqueueMax

            let inRange =
              bothInInstaQueueRange ||
              (diff < candidates[i].range && diff < candidates[j].range)

            // Temporarily removing this until its fixed
            // // Time-in-queue check
            // const anyTooRecent = [candidates[i], candidates[j]].some(
            //   (candidate) => {
            //     if (
            //       candidate.queueId === candidate.priorityQueueId ||
            //       candidate.priorityQueueId === null
            //     )
            //       return false
            //
            //     const match = candidate.timeInQueue?.match(
            //       /<t:(\d+)(?::[a-zA-Z])?>/,
            //     )
            //     if (!match) return false
            //
            //     const tsMs = parseInt(match[1], 10) * 1000
            //     const diffMinutes = (Date.now() - tsMs) / 60000
            //
            //     return diffMinutes < 3
            //   },
            // )
            //
            // inRange = inRange && !anyTooRecent

            if (inRange && diff < minDiff) {
              minDiff = diff
              bestPair = [candidates[i], candidates[j]]
            }
          }
        }

        if (bestPair.length === 2) {
          const now = Date.now()
          if (now - lastMatchCreationTime < MATCH_CREATION_COOLDOWN_MS) {
            break // Rate limit: wait until cooldown passes before creating another match
          }
          lastMatchCreationTime = now

          const matchupUsers = bestPair.map((u) => u.userId)

          // remove users from all queues they are in
          // Wait for all removal operations to complete before creating match
          await Promise.all(
            matchupUsers.map(async (userId) => {
              const userQueues = await getUserQueues(userId)
              await Promise.all(
                userQueues.map((queue) =>
                  removeUserFromQueue(queue.id, userId),
                ),
              )
            }),
          )

          // queue them for the match
          await createMatch(matchupUsers, bestPair[0].queueId)
          break // Only one match per tick
        }
      }

      // Bulk update all elo ranges in a single query
      if (bulkUserIds.length > 0) {
        await pool.query(
          `UPDATE queue_users
           SET current_elo_range = data.new_range
           FROM unnest($1::varchar[], $2::int[], $3::numeric[]) AS data(user_id, queue_id, new_range)
           WHERE queue_users.user_id = data.user_id AND queue_users.queue_id = data.queue_id`,
          [bulkUserIds, bulkQueueIds, bulkNewRanges],
        )
      }
    } catch (err) {
      console.error('Error in global matchmaking:', err)
    } finally {
      // Always release the lock, even if an error occurred
      isRunning = false
    }
  }, speedDefault * 1000)
}

// delete old transcript files in case they dont get deleted  TODO: this should maybe send the data before deleting?
export async function deleteOldTranscriptsCronJob() {
  setInterval(
    async () => {
      const guild = client.guilds.cache.get(process.env.GUILD_ID!)

      const pattern = path
        .join(__dirname, '..', 'logs', `match-*_*.log`)
        .replace(/\\/g, '/')
      const files = await glob(pattern)

      files.map((file) => {
        const channelId = file.split('_').pop()?.replace('.log', '')
        if (!channelId) return
        const channel = guild?.channels.cache.get(channelId) || null
        if (!channel) {
          console.log(`Deleting old transcript file: ${file}`)
          fs.unlinkSync(file)
        }
      })
    },
    5 * 60 * 1000,
  ) // every 5 mins
}

// decay users
export async function runDecayTick() {
  setInterval(
    async () => {
      console.log('DECAY TICK')
      // 0: get data
      const { decay_threshold, decay_interval, decay_grace, decay_amount } =
        await getSettings()
      // 1: all users who have reached decay threshold should have is_decay set to true, and last_decay set to null.
      await addIsDecayToUsers(decay_threshold, decay_grace)
      // 2: all users who have dropped below decay threshold should have is_decay removed, and last_decay set to null.
      await removeIsDecayFromUsers(decay_threshold)
      // 3: all users who still have is_decay == true, and who's last_decay is 'due', should have a decay tick applied, and last_decay set to now. If last_decay is null, set it to the future (after decay_grace)
      await applyDecayToUsers(decay_interval, decay_amount)
    },
    1000 * 60 * 60 * 2, // every 2 hours,
  )
}

// update match count channel every 5 minutes
// the 5 minute interval is a HARD discord limit for voice channel name changes. This CANNOT be changed.
// DO NOT CHANGE THE INTERVAL
export async function updateMatchCountCronJob() {
  setInterval(
    async () => {
      await updateMatchCountChannel()
    },
    5 * 60 * 1000,
  ) // every 5 mins
}

// delete expired strikes every 2 hours
export async function deleteExpiredStrikesCronJob() {
  setInterval(
    async () => {
      try {
        const res = await pool.query(
          `DELETE FROM strikes WHERE expires_at < NOW() RETURNING id`,
        )
        const deletedCount = res.rowCount || 0
        if (deletedCount > 0) {
          console.log(`Deleted ${deletedCount} expired strike(s)`)
        }
      } catch (err) {
        console.error('Error deleting expired strikes:', err)
      }
    },
    2 * 60 * 60 * 1000,
  ) // every 2 hours
}
