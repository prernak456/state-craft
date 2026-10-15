package com.statecraft.controlplane.deployment.api;

import com.statecraft.controlplane.deployment.exception.ActiveDeploymentExistsException;
import com.statecraft.controlplane.deployment.exception.DeploymentLockUnavailableException;
import com.statecraft.controlplane.deployment.exception.DeploymentNotFoundException;
import com.statecraft.controlplane.deployment.exception.IllegalStateTransitionException;
import com.statecraft.controlplane.deployment.exception.StaleFencingTokenException;
import java.time.Instant;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice
public class DeploymentApiExceptionHandler {

    @ExceptionHandler(DeploymentNotFoundException.class)
    public ResponseEntity<ErrorResponse> notFound(DeploymentNotFoundException e) {
        return body(HttpStatus.NOT_FOUND, e.getMessage());
    }

    @ExceptionHandler(ActiveDeploymentExistsException.class)
    public ResponseEntity<ErrorResponse> activeDeploymentExists(ActiveDeploymentExistsException e) {
        return body(HttpStatus.CONFLICT, e.getMessage());
    }

    @ExceptionHandler(IllegalStateTransitionException.class)
    public ResponseEntity<ErrorResponse> illegalTransition(IllegalStateTransitionException e) {
        return body(HttpStatus.CONFLICT, e.getMessage());
    }

    @ExceptionHandler(StaleFencingTokenException.class)
    public ResponseEntity<ErrorResponse> staleFencingToken(StaleFencingTokenException e) {
        return body(HttpStatus.CONFLICT, e.getMessage());
    }

    @ExceptionHandler(DeploymentLockUnavailableException.class)
    public ResponseEntity<ErrorResponse> lockUnavailable(DeploymentLockUnavailableException e) {
        return body(HttpStatus.SERVICE_UNAVAILABLE, e.getMessage());
    }

    private static ResponseEntity<ErrorResponse> body(HttpStatus status, String message) {
        return ResponseEntity.status(status).body(new ErrorResponse(status.value(), message, Instant.now()));
    }

    public record ErrorResponse(int status, String message, Instant timestamp) {
    }
}
