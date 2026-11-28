package com.rafaelnontol.project.recharge_service.controller;

import com.rafaelnontol.project.recharge_service.dto.RechargeV1;
import com.rafaelnontol.project.recharge_service.dto.RechargeV2;
import com.rafaelnontol.project.recharge_service.service.RechargeService;
import org.springframework.web.bind.annotation.*;
import java.util.Map;
import jakarta.validation.Valid;

@RestController
@RequestMapping("/api/recharges")
public class RechargeController {

    private final RechargeService service;

    public RechargeController(RechargeService rechargeService) {
        this.service = rechargeService;
    }

    @PostMapping("/v1")
    public Map<String,Object> v1(@Valid @RequestBody RechargeV1 rechargeV1) {
        service.registrarV1(rechargeV1);
        return Map.of("status", "ACCEPTED", "contrato", "V1", "eventId", rechargeV1.eventId());
    }
    @PostMapping("/v2")
    public Map<String,Object> v2(@Valid @RequestBody RechargeV2 rechargeV2) {
        service.registrarV2(rechargeV2);
        return Map.of("status", "ACCEPTED", "contrato", "V2", "eventId", rechargeV2.eventId());
    }

}