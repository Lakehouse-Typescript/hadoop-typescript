export enum SafeModeAction {
  SAFEMODE_LEAVE = 1,
  SAFEMODE_ENTER = 2,
  SAFEMODE_GET = 3,
  SAFEMODE_FORCE_EXIT = 4,
}

export function isSafeModeAction(value: number): value is SafeModeAction {
  return Number.isInteger(value)
    && value >= SafeModeAction.SAFEMODE_LEAVE
    && value <= SafeModeAction.SAFEMODE_FORCE_EXIT;
}
