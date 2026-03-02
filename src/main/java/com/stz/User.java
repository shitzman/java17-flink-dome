package com.stz;

import lombok.Data;

/**
 * @author shi.tongzhan
 * Create at 2026/2/3
 */
@Data // 如果没装 Lombok，请手动生成 Getter/Setter 和 ToString
public class User {
    private Integer id;
    private Integer deptId;
    private String name;
    private Integer age;
    private String op; // 记录操作类型：c(创建), u(更新), d(删除)
}