package com.pedidos360.backend_pedidos360.repository;

import java.util.List;

import org.springframework.data.jpa.repository.JpaRepository;

import com.pedidos360.backend_pedidos360.model.OrderOwner;

public interface OrderOwnerRepository extends JpaRepository<OrderOwner, Long> {

    List<OrderOwner> findByOwnerOid(String ownerOid);
}
