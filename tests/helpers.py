import uuid


async def register(client, role="customer", **extra):
    email = f"{role}-{uuid.uuid4().hex[:10]}@test.local"
    body = {"email": email, "password": "password123", "role": role, **extra}
    r = await client.post("/api/auth/register", json=body)
    assert r.status_code == 201, r.text
    data = r.json()
    data["email"] = email
    data["password"] = "password123"
    return data


def auth(token):
    return {"Authorization": f"Bearer {token}"}
