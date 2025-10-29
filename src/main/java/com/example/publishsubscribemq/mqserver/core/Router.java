package com.example.publishsubscribemq.mqserver.core;

import com.example.publishsubscribemq.common.exception.MqException;
import com.example.publishsubscribemq.mqserver.core.enums.ExchangeType;

/**
 * 该类用于 bindingKey 和 routingKey 的匹配验证＋单个 bindingKey 或 routingKey 是否满足要求的验证
 */
public class Router {
    public boolean checkBindingKey(String bindingKey) {
        //bindingKey的值是可以为空的-当交换机类型为直接交换机时
        if (bindingKey.length() == 0) return true;
        //bindingKey 是由字母、数字、下划线、或者 * 和 # 通配符组成
        for (int i = 0; i < bindingKey.length(); ) {
            char character = bindingKey.charAt(i);
            if (character >= 'A' && character <= 'Z') {
                i++;
            } else if (character >= 'a' && character <= 'z') {
                i++;
            } else if (character >= '0' && character <= '9') {
                i++;
            } else if (character == '_' || character == '*' || character == '.' || character == '#') {
                i++;
            } else return false;
        }
        //.在正则表达式中表示特殊字符，需要使用\来对.进行转义
        //在Java中语法规定想要使用\也需要使用\来对\做出转义，所以说split的参数为"\\."
        String[] bindTokens = bindingKey.split("\\.");
        //需要确保 # 和 * 都作为单独的部分
        for (String s : bindTokens) {
            if ((s.contains("*") || s.contains("#")) && s.length() > 1) {
                return false;
            }
        }
        //通配符的组成有以下四种情况
        //aaa.bbb.*.#.ccc
        //aaa.bbb.*.*.ccc
        //aaa.bbb.#.*.ccc
        //aaa.bbb.*.*.ccc
        //为了方便，此处我们自己约定生效的只有最后一种情况
        for (int i = 0; i < bindTokens.length - 1; i++) {
            if (bindTokens[i].equals("*") && bindTokens[i + 1].equals("#")) {
                return false;
            } else if (bindTokens[i].equals("#") && bindTokens[i + 1].equals("#")) {
                return false;
            } else if (bindTokens[i].equals("#") && bindTokens[i + 1].equals("*")) {
                return false;
            }
        }
        return true;
    }

    public boolean checkRoutingKey(String routingKey) {
        //routingKey的值是可以为空的--当交换机类型为扇出交换机时
        if (routingKey.length() == 0) return true;
        //routingKey 是由字母、数字、下划线组成
        for (int i = 0; i < routingKey.length(); ) {
            char character = routingKey.charAt(i);
            if (character >= 'A' && character <= 'Z') {
                i++;
            } else if (character >= 'a' && character <= 'z') {
                i++;
            } else if (character >= '0' && character <= '9') {
                i++;
            } else if (character == '.' || character == '_') {
                i++;
            } else return false;
        }
        return true;
    }

    public boolean checkExchangeType(ExchangeType exchangeType, String routingKey, Binding binding) {
        if (exchangeType == ExchangeType.FANOUT) {
            return true;
        } else if (exchangeType == ExchangeType.TOPIC) {
            return routeCatch(routingKey, binding.getBindingKey());
        } else {
            throw new MqException("交换机类型不存在");
        }
    }

    private boolean routeCatch(String routingKey, String bindingKey) {
        int routeIndex = 0;
        int bindIndex = 0;
        String[] routeTokens = routingKey.split("\\.");
        String[] bindTokens = bindingKey.split("\\.");
        while (routeIndex < routeTokens.length && bindIndex < bindTokens.length) {
            String route = routeTokens[routeIndex];
            String bind = bindTokens[bindIndex];
            if (bind.equals("*")) {
                routeIndex++;
                bindIndex++;
            } else if (bind.equals("#")) {
                bindIndex++;
                if (bindIndex == bindTokens.length) {
                    return true;
                } else {
                    //这里规定如果 routeIndex 返回值为 -1 表示匹配失败。
                    routeIndex = findCatch(routeTokens, routeIndex, bindTokens[bindIndex]);
                    if (routeIndex == -1) {
                        return false;
                    }
                    routeIndex++;
                    bindIndex++;
                }
            } else {
                //当抵达这里时表示bind为普通的字符串，此时需要双方的字符串相同
                if (!route.equals(bind)) {
                    return false;
                }
                routeIndex++;
                bindIndex++;
            }
        }
        if (routeIndex != routeTokens.length) return false;
        if (bindIndex != bindTokens.length) {
            for (int i = bindIndex; i < bindTokens.length; i++) {
                if (!bindTokens[i].equals("#")) {
                    return false;
                }
            }
        }

        return true;
    }

    private int findCatch(String[] routeTokens, int routeIndex, String bindToken) {
        for (int i = routeIndex; i < routeTokens.length; i++) {
            if (routeTokens[i].equals(bindToken)) return i;
        }
        return -1;
    }
}
