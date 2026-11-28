package com.rafaelnontol.project.recharge_service.event;

import com.rafaelnontol.project.recharge_service.dto.RechargeV1;
import com.rafaelnontol.project.recharge_service.dto.RechargeV2;

public class RechargeEvents {

    public record V1Requested(RechargeV1 recharge) { }
    public record V2Requested(RechargeV2 recharge) { }

}