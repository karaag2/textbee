import {
  Injectable,
  Logger,
  OnModuleDestroy,
  OnModuleInit,
} from '@nestjs/common'
import { ConfigService } from '@nestjs/config'
import { Connection, Model, Types, createConnection } from 'mongoose'
import {
  WakeQueueMessage,
  WakeQueueMessageSchema,
} from './wake-queue-message.schema'

const DEFAULT_COLLECTION_NAME = 'sms'
const MODEL_NAME = 'WakeQueueMessage'

@Injectable()
export class WakeQueueRepository implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(WakeQueueRepository.name)
  private connection: Connection | null = null
  private model: Model<WakeQueueMessage> | null = null
  private connectPromise: Promise<Model<WakeQueueMessage> | null> | null = null

  constructor(private readonly configService: ConfigService) {}

  async onModuleInit(): Promise<void> {
    if (!this.getUri()) {
      this.logger.warn('WAKE_MONGO_URI is not set; wake queue is inactive')
      return
    }
    try {
      await this.ensureModel()
    } catch (error) {
      this.logger.error(
        `Wake queue initial connection failed: ${error instanceof Error ? error.message : String(error)}`,
      )
    }
  }

  async onModuleDestroy(): Promise<void> {
    if (this.connection) {
      await this.connection.close()
      this.connection = null
      this.model = null
      this.connectPromise = null
    }
  }

  isConfigured(): boolean {
    return Boolean(this.getUri())
  }

  async expireStale(now: Date): Promise<number> {
    const model = await this.ensureModel()
    if (!model) return 0
    const result = await model.updateMany(
      {
        send: false,
        expiresAt: { $lte: now },
      },
      {
        $set: {
          status: 'expired',
          lockedUntil: null,
        },
        $unset: {
          message: '',
        },
      },
    )
    return result.modifiedCount ?? 0
  }

  async claimNext(
    now: Date,
    leaseMs: number,
  ): Promise<WakeQueueMessage | null> {
    const model = await this.ensureModel()
    if (!model) return null
    const lockedUntil = new Date(now.getTime() + leaseMs)
    return model
      .findOneAndUpdate(
        {
          send: false,
          expiresAt: { $gt: now },
          $or: [
            { status: 'pending' },
            { status: { $exists: false } },
            { status: 'processing', lockedUntil: { $lte: now } },
          ],
        },
        {
          $set: {
            status: 'processing',
            lockedUntil,
          },
          $inc: {
            attempts: 1,
          },
        },
        {
          sort: { createdAt: 1, _id: 1 },
          new: true,
        },
      )
      .lean<WakeQueueMessage>()
      .exec()
  }

  async markSent(id: Types.ObjectId, now: Date): Promise<void> {
    const model = await this.ensureModel()
    if (!model) return
    await model.updateOne(
      { _id: id },
      {
        $set: {
          send: true,
          status: 'sent',
          sentAt: now,
          lockedUntil: null,
        },
        $unset: {
          message: '',
          lastError: '',
        },
      },
    )
  }

  async releaseAfterFailure(
    id: Types.ObjectId,
    attempts: number,
    maxAttempts: number,
    errorMessage: string,
  ): Promise<void> {
    const model = await this.ensureModel()
    if (!model) return
    const exhausted = attempts >= maxAttempts
    await model.updateOne(
      { _id: id },
      {
        $set: {
          status: exhausted ? 'failed' : 'pending',
          lockedUntil: null,
          lastError: errorMessage.slice(0, 500),
        },
        ...(exhausted ? { $unset: { message: '' } } : {}),
      },
    )
  }

  private getUri(): string {
    return this.configService.get<string>('WAKE_MONGO_URI')?.trim() ?? ''
  }

  private async ensureModel(): Promise<Model<WakeQueueMessage> | null> {
    if (this.model) {
      return this.model
    }
    const uri = this.getUri()
    if (!uri) {
      return null
    }
    if (!this.connectPromise) {
      this.connectPromise = this.connect(uri).finally(() => {
        this.connectPromise = null
      })
    }
    return this.connectPromise
  }

  private async connect(uri: string): Promise<Model<WakeQueueMessage>> {
    const collectionName =
      this.configService.get<string>('WAKE_COLLECTION_NAME')?.trim() ||
      DEFAULT_COLLECTION_NAME
    const connection = createConnection(uri)
    try {
      await connection.asPromise()
      const model = connection.model<WakeQueueMessage>(
        MODEL_NAME,
        WakeQueueMessageSchema,
        collectionName,
      )
      await model.createIndexes()
      this.connection = connection
      this.model = model
      this.logger.log(`Wake queue connected (collection=${collectionName})`)
      return model
    } catch (error) {
      await connection.close().catch(() => undefined)
      throw error
    }
  }
}
