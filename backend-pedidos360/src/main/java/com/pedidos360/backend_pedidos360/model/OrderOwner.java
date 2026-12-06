package com.pedidos360.backend_pedidos360.model;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

/**
 * Dueño de cada pedido (OID de Azure AD de quien lo creó).
 * Va en una tabla aparte para no tocar la tabla de pedidos existente: Hibernate
 * crea "order_owners" sola (ddl-auto=update) y los pedidos viejos se conservan.
 */
@Entity
@Table(name = "order_owners")
public class OrderOwner {

    @Id
    private Long orderId;

    @Column(nullable = false)
    private String ownerOid;

    public OrderOwner() {
    }

    public OrderOwner(Long orderId, String ownerOid) {
        this.orderId = orderId;
        this.ownerOid = ownerOid;
    }

    public Long getOrderId() {
        return orderId;
    }

    public void setOrderId(Long orderId) {
        this.orderId = orderId;
    }

    public String getOwnerOid() {
        return ownerOid;
    }

    public void setOwnerOid(String ownerOid) {
        this.ownerOid = ownerOid;
    }
}
