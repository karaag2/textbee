import { Schema, Types } from 'mongoose'

export type WakeQueueMessageStatus =
  'pending' | 'processing' | 'sent' | 'expired' | 'failed'

export interface WakeQueueMessage {
  _id: Types.ObjectId
  to: string
  message?: string
  idempotencyKey?: string
  send: boolean
  status: WakeQueueMessageStatus
  expiresAt: Date
  lockedUntil?: Date | null
  nextAttemptAt?: Date | null
  attempts: number
  lastError?: string
  sentAt?: Date | null
  createdAt?: Date
  updatedAt?: Date
}

export const WakeQueueMessageSchema = new Schema<WakeQueueMessage>(
  {
    to: { type: String, required: true },
    message: { type: String },
    idempotencyKey: { type: String },
    send: { type: Boolean, required: true, default: false },
    status: {
      type: String,
      enum: ['pending', 'processing', 'sent', 'expired', 'failed'],
      default: 'pending',
    },
    expiresAt: { type: Date, required: true },
    lockedUntil: { type: Date, default: null },
    nextAttemptAt: { type: Date, default: null },
    attempts: { type: Number, default: 0 },
    lastError: { type: String },
    sentAt: { type: Date, default: null },
  },
  {
    timestamps: true,
    versionKey: false,
  },
)

WakeQueueMessageSchema.index({ send: 1, status: 1, createdAt: 1, expiresAt: 1 })
WakeQueueMessageSchema.index({ send: 1, expiresAt: 1 })
WakeQueueMessageSchema.index(
  { idempotencyKey: 1 },
  {
    unique: true,
    partialFilterExpression: { idempotencyKey: { $type: 'string' } },
  },
)
