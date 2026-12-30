/**
 * Reject an operation with a message for the user.
 *
 * Route handlers answer with `status` and `{ error: message }`; server actions return `{ error: message }`.
 */
export class ApiError extends Error {
  readonly status: number = 400
}

export class ForbiddenError extends ApiError {
  readonly status = 403
}

export class NotFoundError extends ApiError {
  readonly status = 404
}

export class ConflictError extends ApiError {
  readonly status = 409
}

export class UnavailableError extends ApiError {
  readonly status = 503
}
