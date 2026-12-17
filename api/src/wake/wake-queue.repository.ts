import {
  Injectable,
  Logger,
  OnModuleDestroy,
  OnModuleInit,
} from '@nestjs/common'
import { ConfigService } from '@nestjs/config'
import {
  Connection,
  ConnectionStates,
  Model,
  Types,
  createConnection,
} from 'mongoose'
import {
  WakeQueueMessage,
  WakeQueueMessageSchema,
} from './wake-queue-message.schema'

const DEFAULT_COLLECTION_NAME = 'sms'
const MODEL_NAME = 'WakeQueueMessage'
const SERVER_SELECTION_TIMEOUT_MS = 5_000
const SOCKET_TIMEOUT_MS = 15_000

@Injectable()
export class WakeQueueRepository implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(WakeQueueRepository.name)
  private connection: Connection | null = null
  private model: Model<WakeQueueMessage> | null = null
  private connectPromise: Promise<Model<WakeQueueMessage> | null> | null = null
  private destroyed = false
  private configurationBlocked = false

  constructor(private readonly configService: ConfigService) {}

  async onModuleInit(): Promise<void> {
    const uri = this.getUri()
    if (!uri) {
      this.logger.warn('WAKE_MONGO_URI is not set; wake queue is inactive')
      return
    }
    if (this.hasCollectionCollision(uri)) {
      this.configurationBlocked = true
      this.logger.error(
        'WAKE_MONGO_URI targets the same database as MONGO_URI with collection "sms"; wake queue disabled to avoid colliding with TextBee internal sms collection',
      )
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
    this.destroyed = true
    if (this.connectPromise) {
      await this.connectPromise.catch(() => undefined)
      this.connectPromise = null
    }
    if (this.connection) {
      await this.connection.close().catch(() => undefined)
      this.connection = null
      this.model = null
    }
  }

  isConfigured(): boolean {
    return (
      !this.destroyed && !this.configurationBlocked && Boolean(this.getUri())
    )
  }

  async expireStale(now: Date, maxAttempts: number): Promise<number> {
    const model = await this.ensureModel()
    if (!model) return 0

    const expiredResult = await model.updateMany(
      {
        send: false,
        status: { $nin: ['expired', 'failed'] },
        $or: [
          { expiresAt: { $lte: now } },
          { expiresAt: { $exists: false } },
          { expiresAt: null },
        ],
      },
      {
        $set: {
          status: 'expired',
          lockedUntil: null,
          nextAttemptAt: null,
        },
        $unset: {
          message: '',
        },
      },
    )

    await model.updateMany(
      {
        send: false,
        status: 'processing',
        lockedUntil: { $lte: now },
        attempts: { $gte: maxAttempts },
      },
      {
        $set: {
          status: 'failed',
          lockedUntil: null,
          nextAttemptAt: null,
          lastError: 'Processing lease expired after max attempts',
        },
        $unset: {
          message: '',
        },
      },
    )

    return expiredResult.modifiedCount ?? 0
  }

  async claimNext(
    now: Date,
    leaseMs: number,
    maxAttempts: number,
  ): Promise<WakeQueueMessage | null> {
    const model = await this.ensureModel()
    if (!model) return null
    const lockedUntil = new Date(now.getTime() + leaseMs)
    return model
      .findOneAndUpdate(
        {
          send: false,
          expiresAt: { $gt: now },
          $and: [
            {
              $or: [
                { attempts: { $exists: false } },
                { attempts: null },
                { attempts: { $lt: maxAttempts } },
              ],
            },
            {
              $or: [
                { status: 'pending' },
                { status: { $exists: false } },
                { status: 'processing', lockedUntil: { $lte: now } },
              ],
            },
            {
              $or: [
                { nextAttemptAt: { $exists: false } },
                { nextAttemptAt: null },
                { nextAttemptAt: { $lte: now } },
              ],
            },
          ],
        },
        [
          {
            $set: {
              status: 'processing',
              lockedUntil,
              nextAttemptAt: null,
              attempts: { $add: [{ $ifNull: ['$attempts', 0] }, 1] },
            },
          },
        ],
        {
          sort: { createdAt: 1, _id: 1 },
          returnDocument: 'after',
          updatePipeline: true,
        },
      )
      .lean<WakeQueueMessage>()
      .exec()
  }

  async markSent(
    id: Types.ObjectId,
    claimedAttempts: number,
    now: Date,
  ): Promise<boolean> {
    const model = await this.ensureModel()
    if (!model) return false
    const result = await model.updateOne(
      {
        _id: id,
        status: 'processing',
        attempts: claimedAttempts,
      },
      {
        $set: {
          send: true,
          status: 'sent',
          sentAt: now,
          lockedUntil: null,
          nextAttemptAt: null,
        },
        $unset: {
          message: '',
          lastError: '',
        },
      },
    )
    return result.matchedCount === 1
  }

  async markFailed(
    id: Types.ObjectId,
    claimedAttempts: number,
    errorMessage: string,
  ): Promise<void> {
    const model = await this.ensureModel()
    if (!model) return
    await model.updateOne(
      {
        _id: id,
        status: 'processing',
        attempts: claimedAttempts,
      },
      {
        $set: {
          status: 'failed',
          lockedUntil: null,
          nextAttemptAt: null,
          lastError: errorMessage.slice(0, 500),
        },
        $unset: {
          message: '',
        },
      },
    )
  }

  async releaseAfterFailure(
    id: Types.ObjectId,
    claimedAttempts: number,
    maxAttempts: number,
    retryDelayMs: number,
    errorMessage: string,
  ): Promise<void> {
    const model = await this.ensureModel()
    if (!model) return
    const exhausted = claimedAttempts >= maxAttempts
    await model.updateOne(
      {
        _id: id,
        status: 'processing',
        attempts: claimedAttempts,
      },
      {
        $set: {
          status: exhausted ? 'failed' : 'pending',
          lockedUntil: null,
          nextAttemptAt: exhausted ? null : new Date(Date.now() + retryDelayMs),
          lastError: errorMessage.slice(0, 500),
        },
        ...(exhausted ? { $unset: { message: '' } } : {}),
      },
    )
  }

  async releaseWithoutConsumingAttempt(
    id: Types.ObjectId,
    claimedAttempts: number,
    retryDelayMs: number,
    errorMessage: string,
  ): Promise<void> {
    const model = await this.ensureModel()
    if (!model) return
    await model.updateOne(
      {
        _id: id,
        status: 'processing',
        attempts: claimedAttempts,
      },
      {
        $set: {
          status: 'pending',
          lockedUntil: null,
          nextAttemptAt: new Date(Date.now() + retryDelayMs),
          lastError: errorMessage.slice(0, 500),
        },
        $inc: {
          attempts: -1,
        },
      },
    )
  }

  private getUri(): string {
    return this.configService.get<string>('WAKE_MONGO_URI')?.trim() ?? ''
  }

  private getCollectionName(): string {
    return (
      this.configService.get<string>('WAKE_COLLECTION_NAME')?.trim() ||
      DEFAULT_COLLECTION_NAME
    )
  }

  private parseMongoTarget(
    uri: string,
  ): { hosts: string; dbName: string } | null {
    const match = uri.match(
      /^(mongodb(?:\+srv)?):\/\/(?:[^/?@]+@)?([^/?]+)(?:\/([^?]*))?/i,
    )
    if (!match) {
      return null
    }
    const scheme = match[1].toLowerCase()
    const rawHosts = match[2]
    const rawDb = match[3] ?? ''
    const hosts = rawHosts
      .split(',')
      .map((entry) => {
        const lowered = entry.trim().toLowerCase()
        if (scheme === 'mongodb' && lowered.endsWith(':27017')) {
          return lowered.slice(0, -6)
        }
        return lowered
      })
      .filter(Boolean)
      .sort()
      .join(',')
    if (!hosts) {
      return null
    }
    const dbName = (rawDb.split('/')[0] || 'test').toLowerCase()
    return { hosts, dbName }
  }

  private hasCollectionCollision(wakeUri: string): boolean {
    if (this.getCollectionName() !== DEFAULT_COLLECTION_NAME) {
      return false
    }
    const mainUri = this.configService.get<string>('MONGO_URI')?.trim()
    if (!mainUri) {
      return false
    }
    const wakeTarget = this.parseMongoTarget(wakeUri)
    const mainTarget = this.parseMongoTarget(mainUri)
    return (
      wakeTarget !== null &&
      mainTarget !== null &&
      wakeTarget.hosts === mainTarget.hosts &&
      wakeTarget.dbName === mainTarget.dbName
    )
  }

  private async ensureModel(): Promise<Model<WakeQueueMessage> | null> {
    if (!this.isConfigured()) {
      return null
    }
    if (
      this.model &&
      this.connection &&
      this.connection.readyState === ConnectionStates.connected
    ) {
      return this.model
    }
    if (
      this.connection &&
      this.connection.readyState === ConnectionStates.connecting
    ) {
      const readyConnection = await this.connection.asPromise()
      if (
        this.model &&
        readyConnection.readyState === ConnectionStates.connected
      ) {
        return this.model
      }
    }
    if (this.connection) {
      await this.connection.close().catch(() => undefined)
      this.connection = null
      this.model = null
    }
    if (!this.connectPromise) {
      const uri = this.getUri()
      this.connectPromise = this.connect(uri).finally(() => {
        this.connectPromise = null
      })
    }
    return this.connectPromise
  }

  private async connect(uri: string): Promise<Model<WakeQueueMessage> | null> {
    if (this.destroyed) {
      return null
    }
    const collectionName = this.getCollectionName()
    const connection = createConnection(uri, {
      serverSelectionTimeoutMS: SERVER_SELECTION_TIMEOUT_MS,
      socketTimeoutMS: SOCKET_TIMEOUT_MS,
    })
    connection.on('close', () => {
      if (this.connection === connection) {
        this.connection = null
        this.model = null
      }
    })
    try {
      await connection.asPromise()
      if (this.destroyed) {
        await connection.close().catch(() => undefined)
        return null
      }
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
