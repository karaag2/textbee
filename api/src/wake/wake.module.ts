import { Module } from '@nestjs/common'
import { ConfigModule } from '@nestjs/config'
import { GatewayModule } from '../gateway/gateway.module'
import { UsersModule } from '../users/users.module'
import { WakeController } from './wake.controller'
import { WakeQueueRepository } from './wake-queue.repository'
import { WakeService } from './wake.service'

@Module({
  imports: [ConfigModule, GatewayModule, UsersModule],
  controllers: [WakeController],
  providers: [WakeQueueRepository, WakeService],
  exports: [WakeService],
})
export class WakeModule {}
