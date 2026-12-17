export enum RenameOption {
  NONE = 'NONE',
  OVERWRITE = 'OVERWRITE',
  TO_TRASH = 'TO_TRASH',
}

export function isRenameOption(value: number | string): value is RenameOption {
  return value === RenameOption.NONE || value === RenameOption.OVERWRITE || value === RenameOption.TO_TRASH;
}
