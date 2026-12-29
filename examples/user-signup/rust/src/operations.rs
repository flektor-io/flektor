//! The business of the signup. Each function is one step of the workflow.

use flektor_sdk::plugins::api::{Invocation, OperatorError};

use crate::domain::{Account, AccountStatus, Email, VerificationRequest};

pub async fn send_verification(
    request: VerificationRequest,
    _: Invocation,
) -> Result<Email, OperatorError> {
    println!("verification link sent to {}", request.email);

    Ok(Email {
        sent_to: request.email,
    })
}

pub async fn activate_account(
    account: Account,
    _: Invocation,
) -> Result<AccountStatus, OperatorError> {
    println!("account {} activated", account.user_id);

    Ok(AccountStatus {
        status: "active".into(),
    })
}

pub async fn expire_account(
    account: Account,
    _: Invocation,
) -> Result<AccountStatus, OperatorError> {
    println!(
        "account {} expired, nobody clicked the link",
        account.user_id
    );

    Ok(AccountStatus {
        status: "expired".into(),
    })
}
