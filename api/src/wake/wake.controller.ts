import { timingSafeEqual } from 'crypto'
import {
  Controller,
  Headers,
  HttpCode,
  HttpStatus,
  Post,
  UnauthorizedException,
} from '@nestjs/common'
import { ConfigService } from '@nestjs/config'
import { ApiExcludeController } from '@nestjs/swagger'
import { WakeService } from './wake.service'

@ApiExcludeController()
@Controller('wake')
export class WakeController {
  constructor(
    private readonly wakeService: WakeService,
    private readonly configService: ConfigService,
  ) {}

  @Post()
  @HttpCode(HttpStatus.OK)
  wake(@Headers('x-wake-secret') providedSecret?: string): { status: string } {
    this.assertAuthorized(providedSecret)
    this.wakeService.triggerDrain()
    return { status: 'ok' }
  }

  private assertAuthorized(providedSecret?: string): void {
    const expectedSecret = this.configService.get<string>('WAKE_SECRET')?.trim()
    if (!expectedSecret) {
      return
    }
    if (!providedSecret) {
      throw new UnauthorizedException()
    }
    const expectedBuffer = Buffer.from(expectedSecret)
    const providedBuffer = Buffer.from(providedSecret)
    if (
      expectedBuffer.length !== providedBuffer.length ||
      !timingSafeEqual(expectedBuffer, providedBuffer)
    ) {
      throw new UnauthorizedException()
    }
  }
}
