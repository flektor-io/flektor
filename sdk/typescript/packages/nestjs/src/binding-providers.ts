import type { LogPolicy, LogSink } from '@flektor-io/contracts';
import type { InjectionToken, Provider } from '@nestjs/common';
import type { ModuleRef } from '@nestjs/core';
import type {
  ConfiguredLogSink,
  LogSinkBinding,
  PortBinding,
} from './ports.js';
import { FLEKTOR_LOG_POLICY, FLEKTOR_LOG_SINKS } from './tokens.js';

export function createLogSinkProviders(
  sinks: readonly LogSinkBinding[] | undefined,
): Provider[] {
  if (!sinks?.length) return [];
  const tokens = sinks.map(() => Symbol('@flektor-io:log-sink-entry'));
  const providers = sinks.flatMap<Provider>((binding, index) => {
    const token = tokens[index] as InjectionToken;
    const provider = configuredLogSinkProvider(token, binding);
    return [...('useClass' in binding ? [binding.useClass] : []), provider];
  });
  return [
    ...providers,
    {
      provide: FLEKTOR_LOG_SINKS,
      inject: tokens,
      useFactory: (...entries: ConfiguredLogSink[]) => entries,
    },
  ];
}

export function createLogPolicyProviders(
  policy: LogPolicy | PortBinding<LogPolicy> | undefined,
): Provider[] {
  if (!policy || !isPortBinding(policy)) return [];
  if ('useClass' in policy)
    return [
      policy.useClass,
      { provide: FLEKTOR_LOG_POLICY, useExisting: policy.useClass },
    ];
  if ('useFactory' in policy)
    return [
      {
        provide: FLEKTOR_LOG_POLICY,
        useFactory: policy.useFactory,
        inject: policy.inject ?? [],
      },
    ];
  return [{ provide: FLEKTOR_LOG_POLICY, useExisting: policy.useExisting }];
}

export async function resolveAsyncBinding(
  value: unknown,
  moduleRef: ModuleRef,
): Promise<unknown> {
  if (!isPortBinding(value)) return value;
  if ('useClass' in value) return moduleRef.create(value.useClass);
  if ('useExisting' in value)
    return moduleRef.get(value.useExisting, { strict: false });
  const dependencies = (value.inject ?? []).map((token) =>
    moduleRef.get(token, { strict: false }),
  );
  return value.useFactory(...(dependencies as never[]));
}

function configuredLogSinkProvider(
  token: InjectionToken,
  binding: LogSinkBinding,
): Provider {
  if ('useClass' in binding)
    return {
      provide: token,
      useFactory: (sink: LogSink) => ({ sink, policy: binding.policy }),
      inject: [binding.useClass],
    };
  if ('useExisting' in binding)
    return {
      provide: token,
      useFactory: (sink: LogSink) => ({ sink, policy: binding.policy }),
      inject: [binding.useExisting],
    };
  return {
    provide: token,
    useFactory: async (...args: never[]) => ({
      sink: await binding.useFactory(...args),
      policy: binding.policy,
    }),
    inject: binding.inject ?? [],
  };
}

function isPortBinding(value: unknown): value is PortBinding<unknown> {
  return (
    typeof value === 'object' &&
    value !== null &&
    ('useClass' in value || 'useExisting' in value || 'useFactory' in value)
  );
}
