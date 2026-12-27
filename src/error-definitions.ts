export class CapacityReservationPlanningError extends Error {
  override readonly name =
    'org.apache.hadoop.yarn.server.resourcemanager.reservation.exceptions.PlanningException';
}

export class CapacitySchedulerQueueError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'CapacitySchedulerQueueError';
  }
}

export class ConfigurationError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = 'ConfigurationError';
  }
}

export class IllegalArgumentException extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = new.target.name;
  }
}

export class IOException extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = new.target.name;
  }
}

export class ShellUsageError extends Error {}

export class YarnApplicationTimeoutError extends Error {
  override readonly name = 'org.apache.hadoop.yarn.exceptions.YarnException';
}

export class YarnResourceProfileNotFoundError extends Error {
  override readonly name = 'org.apache.hadoop.yarn.exceptions.YarnException';
}

export class YarnWebRequestError extends Error {
  constructor(
    readonly status: number,
    message: string,
  ) {
    super(message);
  }
}

/** Match filesystem, stream and other Hadoop I/O failures. */
export function isIOException(error: unknown): error is IOException {
  return error instanceof IOException;
}
