import http from "k6/http";
import { check } from "k6";

export const options = {
    stages: [
        { duration: '5s', target: 50},
        { duration: '15s', target: 100},
        { duration: '5s', target: 0},
    ]
}

export default function () {
    const clientId = (__VU % 10) + 1;

    const payload = JSON.stringify({
        source: 'checkout-service',
        type: "payment.succeeded",
        payload: {
            amount: 49.90,
            currency: 'EUR'
        }
    });

    const params = {
        headers: {
            'Content-Type': 'application/json',
            'X-API-KEY': `{benchmark-client-${clientId}}`
        }
    }

    const res = http.post('http://localhost:8080/v1/events', payload, params);

    check(res, {
        'Status 202 or 429': (r) => r.status === 202 || r.status === 429
    });
}