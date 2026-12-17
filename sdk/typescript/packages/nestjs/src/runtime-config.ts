import {
  isRuntimeConfigProvider,
  isRuntimeConfigSnapshot,
  RuntimeConfigManager,
  type RuntimeConfigProvider,
  type RuntimeConfigSnapshot,
  type RuntimeConfigValues,
} from '@flektor-io/contracts';
import type { OnApplicationShutdown, OnModuleInit } from '@nestjs/common';
import { Inject, Injectable } from '@nestjs/common';
import type { FlektorModuleOptions } from './ports.js';
import { FLEKTOR_OPTIONS } from './tokens.js';

type RuntimeConfigInput =
  | RuntimeConfigValues
  | RuntimeConfigSnapshot
  | RuntimeConfigProvider;

@Injectable()
export class FlektorRuntimeConfigService
  implements OnModuleInit, OnApplicationShutdown
{
  private managerValue: RuntimeConfigManager | undefined;
  private startValue: Promise<void> | undefined;
  private readonly options: FlektorModuleOptions;

  constructor(
    @Inject(FLEKTOR_OPTIONS)
    options: FlektorModuleOptions,
  ) {
    this.options = options;
  }

  get manager(): RuntimeConfigManager | undefined {
    return this.managerValue;
  }

  get snapshot() {
    return this.managerValue?.snapshot;
  }

  async onModuleInit(): Promise<void> {
    await this.start();
  }

  async start(): Promise<void> {
    if (this.startValue) return this.startValue;
    this.startValue = (async () => {
      const input = this.options.runtimeConfig as
        | RuntimeConfigInput
        | undefined;
      if (input && isRuntimeConfigProvider(input)) {
        this.managerValue = await RuntimeConfigManager.fromProvider(
          input,
          this.options.runtimeConfigReload,
        );
      } else if (input && isRuntimeConfigSnapshot(input)) {
        this.managerValue = RuntimeConfigManager.fromSnapshot(
          input,
          this.options.runtimeConfigReload,
        );
      } else if (input) {
        this.managerValue = RuntimeConfigManager.fromValues(input);
      }
      await this.managerValue?.start();
    })();
    return this.startValue;
  }

  reload(): Promise<boolean> {
    return this.managerValue?.reload() ?? Promise.resolve(false);
  }

  async onApplicationShutdown(): Promise<void> {
    await this.managerValue?.stop();
  }
}
