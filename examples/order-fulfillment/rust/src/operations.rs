//! The business of the shop. Each function is one step of the workflow.

use flektor_sdk::plugins::api::{ConnectorErrorKind, Invocation, OperatorError};

use crate::domain::{
    Charge, Done, Payment, Reservation, Risk, RiskRequest, Shipment, StockRequest,
};

pub async fn reserve_stock(
    request: StockRequest,
    _: Invocation,
) -> Result<Reservation, OperatorError> {
    log("reserve", &format!("{} products", request.items.len()));

    Ok(Reservation {
        reservation: "res-7".into(),
    })
}

pub async fn release_stock(stock: Reservation, _: Invocation) -> Result<Done, OperatorError> {
    log("release", &stock.reservation);

    Ok(Done {})
}

pub async fn score_risk(request: RiskRequest, _: Invocation) -> Result<Risk, OperatorError> {
    log("risk", &format!("{} scores 12", request.customer));

    Ok(Risk { score: 12 })
}

/// A real provider receives `invocation.idempotency_key`. The key stays the same in every
/// retry, so the customer pays once.
pub async fn charge_customer(
    charge: Charge,
    invocation: Invocation,
) -> Result<Payment, OperatorError> {
    let attempt = invocation.attempt;

    if attempt < 3 {
        log(
            "charge",
            &format!("attempt {attempt}, provider unavailable"),
        );

        return Err(
            OperatorError::new("APP.PAYMENT.UNAVAILABLE", "the provider is unavailable")
                .with_kind(ConnectorErrorKind::Transient),
        );
    }

    log(
        "charge",
        &format!("attempt {attempt}, {} accepted", charge.total),
    );

    Ok(Payment {
        receipt: "pay-31".into(),
    })
}

pub async fn refund_customer(payment: Payment, _: Invocation) -> Result<Done, OperatorError> {
    log("refund", &payment.receipt);

    Ok(Done {})
}

pub async fn create_shipment(stock: Reservation, _: Invocation) -> Result<Shipment, OperatorError> {
    if has_flag("--no-courier") {
        log("ship", "no courier serves this address");

        return Err(OperatorError::new(
            "APP.SHIPPING.UNSERVED",
            "no courier serves this address",
        ));
    }

    log(
        "ship",
        &format!("{} leaves the warehouse", stock.reservation),
    );

    Ok(Shipment {
        tracking: "trk-90".into(),
    })
}

pub fn has_flag(flag: &str) -> bool {
    std::env::args().any(|argument| argument == flag)
}

pub fn log(step: &str, detail: &str) {
    println!("{step:<9} {detail}");
}
