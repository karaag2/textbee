import { Controller, Get, HttpCode, HttpStatus, Post } from '@nestjs/common'
import { ApiExcludeController } from '@nestjs/swagger'
import { SkipThrottle } from '@nestjs/throttler'
import { WakeService } from './wake.service'

@ApiExcludeController()
@SkipThrottle()
@Controller('wake')
export class WakeController {
  constructor(private readonly wakeService: WakeService) {}

  @Post()
  @HttpCode(HttpStatus.OK)
  wakePost(): { status: string } {
    this.wakeService.triggerDrain()
    return { status: 'ok' }
  }

  @Get()
  @HttpCode(HttpStatus.OK)
  wakeGet(): { status: string } {
    this.wakeService.triggerDrain()
    return { status: 'ok' }
  }
}
