import { Injectable, Logger } from '@nestjs/common'
import { ConfigService } from '@nestjs/config'
import { SendSMSInputDTO } from '../gateway/gateway.dto'
import { GatewayService } from '../gateway/gateway.service'
import { UsersService } from '../users/users.service'
import { WakeQueueMessage } from './wake-queue-message.schema'
import { WakeQueueRepository } from './wake-queue.repository'

const DEFAULT_LEASE_MS = 60_000
const DEFAULT_MAX_ATTEMPTS = 3
const MAX_MESSAGES_PER_RUN = 100

@Injectable()
export class WakeService {
  private readonly logger = new Logger(WakeService.name)
  private draining = false
  private rerunRequested = false

  constructor(
    private readonly configService: ConfigService,
    private readonly repository: WakeQueueRepository,
    private readonly gatewayService: GatewayService,
    private readonly usersService: UsersService,
  ) {}

  triggerDrain(): void {
    if (!this.repository.isConfigured()) {
      return
    }
    if (this.draining) {
      this.rerunRequested = true
      return
    }
    void this.runDrainLoop()
  }

  private async runDrainLoop(): Promise<void> {
    this.draining = true
    try {
      do {
        this.rerunRequested = false
        await this.drainOnce()
      } while (this.rerunRequested)
    } catch (error) {
      this.logger.error(`Wake drain failed: ${this.formatError(error)}`)
    } finally {
      this.draining = false
    }
  }

  async drainOnce(): Promise<number> {
    if (!this.repository.isConfigured()) {
      return 0
    }

    const now = new Date()
    const expiredCount = await this.repository.expireStale(now)
    if (expiredCount > 0) {
      this.logger.log(`Expired ${expiredCount} stale queued SMS`)
    }

    const deviceId = await this.resolveDeviceId()
    if (!deviceId) {
      return 0
    }

    let processed = 0
    while (processed < MAX_MESSAGES_PER_RUN) {
      const claimTime = new Date()
      const queued = await this.repository.claimNext(
        claimTime,
        DEFAULT_LEASE_MS,
      )
      if (!queued) {
        break
      }
      await this.dispatchClaimed(deviceId, queued)
      processed += 1
    }

    if (processed > 0) {
      this.logger.log(`Wake drain processed ${processed} queued SMS`)
    }
    return processed
  }

  private async dispatchClaimed(
    deviceId: string,
    queued: WakeQueueMessage,
  ): Promise<void> {
    if (!queued.message || !queued.to) {
      await this.repository.releaseAfterFailure(
        queued._id,
        DEFAULT_MAX_ATTEMPTS,
        DEFAULT_MAX_ATTEMPTS,
        'Missing recipient or message',
      )
      return
    }

    try {
      const payload = Object.assign(new SendSMSInputDTO(), {
        recipients: [queued.to],
        message: queued.message,
      })
      await this.gatewayService.sendSMS(deviceId, payload)
      await this.repository.markSent(queued._id, new Date())
    } catch (error) {
      const errorMessage = this.formatError(error)
      this.logger.warn(
        `Failed to dispatch queued SMS ${queued._id.toString()}: ${errorMessage}`,
      )
      await this.repository.releaseAfterFailure(
        queued._id,
        queued.attempts,
        DEFAULT_MAX_ATTEMPTS,
        errorMessage,
      )
    }
  }

  private async resolveDeviceId(): Promise<string | null> {
    const explicitDeviceId = this.configService
      .get<string>('WAKE_DEVICE_ID')
      ?.trim()
    const userEmail = this.configService.get<string>('WAKE_USER_EMAIL')?.trim()

    if (explicitDeviceId && !userEmail) {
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
      this.logger.warn(`Wake user not found for email=${userEmail}`)
      return null
    }

    const device = await this.gatewayService.resolveSenderDevice(
      user,
      explicitDeviceId || undefined,
    )
    return device._id.toString()
  }

  private formatError(error: unknown): string {
    if (error instanceof Error) {
      return error.message
    }
    return String(error)
  }
}
