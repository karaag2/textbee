import {
  HttpException,
  HttpStatus,
  Injectable,
  Logger,
  OnApplicationBootstrap,
  OnModuleDestroy,
  OnModuleInit,
} from '@nestjs/common'
import { ConfigService } from '@nestjs/config'
import { Types } from 'mongoose'
import { SendSMSInputDTO } from '../gateway/gateway.dto'
import { GatewayService } from '../gateway/gateway.service'
import { PartiallySentError } from '../gateway/partially-sent.error'
import { UsersService } from '../users/users.service'
import { WakeQueueMessage } from './wake-queue-message.schema'
import { WakeQueueRepository } from './wake-queue.repository'

const DEFAULT_LEASE_MS = 60_000
const DEFAULT_MAX_ATTEMPTS = 3
const TRANSIENT_RETRY_DELAY_MS = 15_000
const GLOBAL_ABORT_RETRY_DELAY_MS = 30_000
const MAX_MESSAGES_PER_RUN = 100
const MARK_SENT_RETRY_DELAYS_MS = [100, 300, 1_000]

const GLOBAL_ABORT_ERROR_PATTERNS = [
  'device does not exist or is not enabled',
  'no enabled device',
  'verify your email',
  'account is banned',
  'plan limit',
  'quota',
]

const PERMANENT_MESSAGE_ERROR_PATTERNS = [
  'message cannot be blank',
  'invalid recipients',
  'invalid phone',
  'message is too long',
  'bytes long. the limit is',
  'must be text',
  'exceeds',
  'sim_slot_empty',
]

type DispatchOutcome = 'sent' | 'retryable' | 'permanent_failed' | 'abort_run'

@Injectable()
export class WakeService
  implements OnModuleInit, OnApplicationBootstrap, OnModuleDestroy
{
  private readonly logger = new Logger(WakeService.name)
  private draining = false
  private rerunRequested = false
  private stopping = false
  private activeDrainPromise: Promise<void> | null = null
  private retryTimer: NodeJS.Timeout | undefined

  constructor(
    private readonly configService: ConfigService,
    private readonly repository: WakeQueueRepository,
    private readonly gatewayService: GatewayService,
    private readonly usersService: UsersService,
  ) {}

  onModuleInit(): void {
    if (!this.repository.isConfigured()) {
      return
    }
    const explicitDeviceId = this.configService
      .get<string>('WAKE_DEVICE_ID')
      ?.trim()
    const userEmail = this.configService.get<string>('WAKE_USER_EMAIL')?.trim()
    if (!explicitDeviceId && !userEmail) {
      this.logger.warn(
        'WAKE_MONGO_URI is configured but neither WAKE_DEVICE_ID nor WAKE_USER_EMAIL is set',
      )
    }
  }

  onApplicationBootstrap(): void {
    this.triggerDrain()
  }

  async onModuleDestroy(): Promise<void> {
    this.stopping = true
    clearTimeout(this.retryTimer)
    this.rerunRequested = false
    if (this.activeDrainPromise) {
      await this.activeDrainPromise.catch(() => undefined)
    }
  }

  triggerDrain(): void {
    if (this.stopping || !this.repository.isConfigured()) {
      return
    }
    if (this.draining) {
      this.rerunRequested = true
      return
    }
    this.activeDrainPromise = this.runDrainLoop().finally(() => {
      this.activeDrainPromise = null
    })
  }

  private async runDrainLoop(): Promise<void> {
    this.draining = true
    try {
      do {
        this.rerunRequested = false
        const { processed, aborted } = await this.drainOnce()
        if (!this.stopping && !aborted && processed >= MAX_MESSAGES_PER_RUN) {
          this.rerunRequested = true
        }
      } while (!this.stopping && this.rerunRequested)
    } catch (error) {
      this.logger.error(`Wake drain failed: ${this.formatError(error)}`)
    } finally {
      this.draining = false
    }
  }

  async drainOnce(): Promise<{ processed: number; aborted: boolean }> {
    if (!this.repository.isConfigured()) {
      return { processed: 0, aborted: false }
    }

    const now = new Date()
    const expiredCount = await this.repository.expireStale(
      now,
      DEFAULT_MAX_ATTEMPTS,
    )
    if (expiredCount > 0) {
      this.logger.log(`Expired ${expiredCount} stale queued SMS`)
    }

    const deviceId = await this.resolveDeviceId()
    if (!deviceId) {
      return { processed: 0, aborted: true }
    }

    let processed = 0
    let aborted = false
    while (!this.stopping && processed < MAX_MESSAGES_PER_RUN) {
      const claimTime = new Date()
      const queued = await this.repository.claimNext(
        claimTime,
        DEFAULT_LEASE_MS,
        DEFAULT_MAX_ATTEMPTS,
      )
      if (!queued) {
        break
      }
      const outcome = await this.dispatchClaimed(deviceId, queued)
      processed += 1
      if (outcome === 'abort_run') {
        aborted = true
        break
      }
    }

    if (processed > 0) {
      this.logger.log(`Wake drain processed ${processed} queued SMS`)
    }
    return { processed, aborted }
  }

  private async dispatchClaimed(
    deviceId: string,
    queued: WakeQueueMessage,
  ): Promise<DispatchOutcome> {
    if (!queued.message || !queued.to) {
      await this.repository.markFailed(
        queued._id,
        queued.attempts,
        'Missing recipient or message',
      )
      return 'permanent_failed'
    }

    let dispatched = false
    try {
      const payload = Object.assign(new SendSMSInputDTO(), {
        recipients: [queued.to],
        message: queued.message,
      })
      await this.gatewayService.sendSMS(deviceId, payload)
      dispatched = true
    } catch (error) {
      if (error instanceof PartiallySentError) {
        dispatched = true
        this.logger.warn(
          `Queued SMS ${queued._id.toString()} partially dispatched; marking sent to avoid duplicate delivery`,
        )
      } else {
        return this.handleSendFailure(queued, error)
      }
    }

    if (dispatched) {
      await this.markSentWithRetry(queued._id, queued.attempts)
    }
    return 'sent'
  }

  private async handleSendFailure(
    queued: WakeQueueMessage,
    error: unknown,
  ): Promise<DispatchOutcome> {
    const errorMessage = this.formatError(error)
    const status =
      error instanceof HttpException ? error.getStatus() : undefined
    const lowered = errorMessage.toLowerCase()

    if (
      status === HttpStatus.TOO_MANY_REQUESTS ||
      status === HttpStatus.FORBIDDEN ||
      GLOBAL_ABORT_ERROR_PATTERNS.some((pattern) => lowered.includes(pattern))
    ) {
      this.logger.warn(
        `Aborting wake drain on sender-level error for SMS ${queued._id.toString()}: ${errorMessage}`,
      )
      await this.repository.releaseWithoutConsumingAttempt(
        queued._id,
        queued.attempts,
        GLOBAL_ABORT_RETRY_DELAY_MS,
        errorMessage,
      )
      return 'abort_run'
    }

    if (
      status === HttpStatus.BAD_REQUEST &&
      PERMANENT_MESSAGE_ERROR_PATTERNS.some((pattern) =>
        lowered.includes(pattern),
      )
    ) {
      this.logger.warn(
        `Permanent validation failure for queued SMS ${queued._id.toString()}: ${errorMessage}`,
      )
      await this.repository.markFailed(
        queued._id,
        queued.attempts,
        errorMessage,
      )
      return 'permanent_failed'
    }

    this.logger.warn(
      `Transient failure dispatching queued SMS ${queued._id.toString()}: ${errorMessage}`,
    )
    await this.repository.releaseAfterFailure(
      queued._id,
      queued.attempts,
      DEFAULT_MAX_ATTEMPTS,
      TRANSIENT_RETRY_DELAY_MS,
      errorMessage,
    )
    this.scheduleRetry()
    return 'retryable'
  }

  private scheduleRetry(): void {
    clearTimeout(this.retryTimer)
    if (this.stopping) {
      return
    }
    this.retryTimer = setTimeout(
      () => this.triggerDrain(),
      TRANSIENT_RETRY_DELAY_MS,
    )
  }

  private async markSentWithRetry(
    id: Types.ObjectId,
    claimedAttempts: number,
  ): Promise<void> {
    for (let index = 0; index <= MARK_SENT_RETRY_DELAYS_MS.length; index += 1) {
      try {
        await this.repository.markSent(id, claimedAttempts, new Date())
        return
      } catch (error) {
        const delayMs = MARK_SENT_RETRY_DELAYS_MS[index]
        if (delayMs === undefined) {
          this.logger.error(
            `CRITICAL: queued SMS ${id.toString()} was dispatched but markSent failed after retries: ${this.formatError(error)}`,
          )
          return
        }
        await this.sleep(delayMs)
      }
    }
  }

  private async resolveDeviceId(): Promise<string | null> {
    const explicitDeviceId = this.configService
      .get<string>('WAKE_DEVICE_ID')
      ?.trim()
    const userEmail = this.configService.get<string>('WAKE_USER_EMAIL')?.trim()

    if (explicitDeviceId && !userEmail) {
      if (!Types.ObjectId.isValid(explicitDeviceId)) {
        this.logger.warn('WAKE_DEVICE_ID is not a valid ObjectId')
        return null
      }
      return explicitDeviceId
    }

    if (!userEmail) {
      this.logger.warn(
        'Neither WAKE_DEVICE_ID nor WAKE_USER_EMAIL is configured',
      )
      return null
    }

    const user = await this.usersService.findOne({ email: userEmail })
    if (!user) {
      this.logger.warn(`Wake user not found for configured WAKE_USER_EMAIL`)
      return null
    }

    try {
      const device = await this.gatewayService.resolveSenderDevice(
        user,
        explicitDeviceId || undefined,
      )
      return device._id.toString()
    } catch (error) {
      this.logger.warn(
        `Wake sender device unavailable: ${this.formatError(error)}`,
      )
      return null
    }
  }

  private formatError(error: unknown): string {
    let raw: string
    if (error instanceof HttpException) {
      const response = error.getResponse()
      if (typeof response === 'string') {
        raw = response
      } else if (typeof response === 'object' && response !== null) {
        const record = response as Record<string, unknown>
        const candidate = record.error ?? record.message
        raw =
          typeof candidate === 'string'
            ? candidate
            : Array.isArray(candidate)
              ? candidate.join(', ')
              : error.message
      } else {
        raw = error.message
      }
    } else if (error instanceof Error) {
      raw = error.message
    } else {
      raw = String(error)
    }
    return raw.replace(/\+?\d[\d\s-]{6,16}\d/g, '[redacted-phone]')
  }

  private sleep(ms: number): Promise<void> {
    return new Promise((resolve) => setTimeout(resolve, ms))
  }
}
